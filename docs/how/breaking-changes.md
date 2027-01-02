---
title: Breaking Changes by Version
description: "Breaking changes, deprecations and required migration steps for each DataHub release."
---

# Breaking Changes by Version

:::tip Looking for how to upgrade?

See [Upgrading DataHub](upgrading-datahub.md) for the steps, including taking a backup first.
This page is the per-version reference you consult along the way: read every version between
the one you are on and the one you are moving to, not just the target.

:::

## Next

### System update: a read-only analysis of what the retired-entity cleanup will delete, and a typed cleanup report

**Affected:** operators who upgrade to a release that retires an entity type or aspect, and anyone who reads the retired-entity cleanup's records, metrics or log lines.

**Before:** the only way to see what the cleanup would delete was a report-only `SystemUpdateNonBlocking` run of the new release, and each tombstone's outcome was saved only as the untyped `dataHubUpgradeResult` map.

**Now:**

- **`datahub-upgrade` gains an upgrade, `PreUpgradeCleanupAnalysis`.** Run it from the image of the release you are about to install, against the environment as it is before the upgrade: `datahub-upgrade -u PreUpgradeCleanupAnalysis`.
  - It runs the cleanup's checks and lookups for every entity type and aspect the new release retires, and deletes nothing. It takes no lock and saves no record, and it runs while the previous release keeps serving. It reads the record the last deleting cleanup run saved, so referrers that run couldn't remove are counted too; if a record can't be read, the report is incomplete.
  - It logs one JSON line per retired name (`"event":"pre-upgrade-cleanup-analysis.tombstone"`) and one for the run (`"event":"pre-upgrade-cleanup-analysis.run"`). Each line sorts what it found: `safeToDelete.ownData` (the type's or aspect's own rows, search documents, graph edges and system metadata), `safeToDelete.dependentRecords` (records that exist only for entities of the type, such as an incident on one), `safeToDelete.editedReferences` (references the cleanup removes itself, such as a browse path entry), `needsAdmin` (references that stop the cleanup until someone removes them, such as a policy or a saved view that names the type, each with its urn and field), `needsSupport` (references the cleanup can't remove safely and no UI deletes; they are left in place, don't stop the delete, and can be tidied through the API) and `notLookedUp` (places that weren't read, with the reason).
  - It reads the cleanup history and decides each retired name as the upgrade will. A tombstone that already settled gets a line with `verdict` `SETTLED` and is not scanned again, unless `forceRescanTombstones` names it. Otherwise a tombstone's `verdict` is the first that applies: `NEEDS_ADMIN` (something is listed under `needsAdmin`), `INCOMPLETE` (a check or lookup couldn't finish or skipped the tombstone, or the history couldn't be read, so the counts may be short), `WAITING` (the upgrade doesn't delete it yet; `waitReason` says why and `deleteAfterRelease` names the release after which an upgrade can, so an upgrade from that release deletes it) or `SAFE_TO_DELETE` (nothing stops the delete; the upgrade deletes it when the cleanup is on and the name isn't paused).
  - The run's `verdict` is `NEEDS_ADMIN`, then `INCOMPLETE`, then `SAFE_TO_DELETE`. It also counts `tombstonesWaiting` and `tombstonesSettled`.
  - Only places under `needsAdmin` and `needsSupport` list records: up to 20 each and 500 per tombstone. Every place has `found`, the full count.
  - On Kubernetes the run line is also the container's termination message, so a caller reads the verdict from the pod status (`.status.containerStatuses[].state.terminated.message`) without parsing the log. Where `/dev/termination-log` doesn't exist, nothing is written.
  - The job exits 1 when the report is incomplete, for example because search couldn't be read, and on any other failure.
  - It doesn't need `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_ENABLED`, and it needs no access to the Kubernetes API.
- **Each tombstone's record gets a typed report, the `retiredCleanupReport` aspect**, on the same `dataHubUpgrade` urn. Each run that saves the record replaces it. It holds `tombstone`, `status` (the `cleanupStatus`), `runResult` (the record's `status`), `reportOnly`, `release`, `cameFromRelease`, `deleteAfterRelease`, `notDeletedReason`, `reason`, `error`, `origins`, `needsAdmin` (the count of references found by `STOP` lookups), `needsSupport` (the count of references it leaves in place that no UI deletes, including the referrers it keeps), `leftToExpire` (the count of usage statistics' top users of the type, which the cleanup leaves to expire with the usage retention) and `stores`, the counts of each store with its `level`, `skipReason` and `error`. Unlike the analysis's log lines, it lists no records. Like any `dataHubUpgrade` aspect, reading it through OpenAPI or Rest.li needs the Manage System Operations privilege.
- **`cleanupStatus` gains `DELETING`.** While a run deletes, the record and its typed report say `DELETING`; a record that keeps it means that run stopped while deleting.
- **The `datahub.system_update.delete_retired_entities.tombstones` counter** can also have status `REFERENCES_LEFT`, and is tagged `cleanupStatus` (`WAITING`, `NEEDS_ADMIN`, `READY`, `DELETED` or `SETTLED`).
- **A third log line, `"event": "delete-retired-entities.report"`**, follows each tombstone's line, with `runId` and the fields of its `retiredCleanupReport`.

**What to do:**

- Before an upgrade to a release that retires a name, run `PreUpgradeCleanupAnalysis` from the new image and remove what it lists under `needsAdmin`.
- If you parse the cleanup's log lines by `event`, expect the new `delete-retired-entities.report` line.

### System update: the retired-entity cleanup removes references and deletes retired aspects' data, off by default

**Affected:** operators of `SystemUpdateNonBlocking` with `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_ENABLED=true`, and of the combined `SystemUpdate` job when `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IN_COMBINED_JOB=true` too (the Docker Compose quickstart sets it), and entity registry plugins that retire names. Nothing changes until a release retires an entity type or aspect.

**Before:** the cleanup's tombstones had to be listed by hand, any reference to a retired entity type skipped its tombstone until an admin removed it, and a retired aspect's data was reported but not deleted.

**Now:**

- **Tombstones come from the entity registry** the job runs with: the `retired` section of the core `entity-registry.yml` and of any plugin registry merged into it. Entity types come first, sorted by name, each with its `cascade` setting, then aspects. An aspect whose entity type is itself retired gets no tombstone of its own. Each tombstone's record lists under `origins` the registries that retire it, such as `core` or `plugin <name> <version>`.
- **Graph edges into the type are sorted by the field that makes them.** The lookup groups edges by source entity type and relationship and finds the `@Relationship` fields that make them. Edges made only by fields the cleanup can remove the urn from are `WARN` references. Every other edge is left in place and reported at `SUPPORT` level, with samples, and doesn't stop the delete; the record says why under `incomingEdges.stopReason.<i>`.
- **The type's urns are removed from other entities' `@Relationship` fields**, after the records about the type are deleted and before the type's own data: a urn in a list loses its element and a urn in an optional field is unset, one write per referring aspect, through the normal write path and conditional on the version read, retried up to 5 times on a conflict. A urn in a required single field or in the referring entity's key is left and reported, unless the type's registry entry sets `cascade: true`; then the aspect is hard-deleted, or, for a key, the entity is deleted by urn from each store. A field where removing the urn could widen what the record allows is always left. A referrer that fails or changed since the lookup stays pending (`relationships.pending.<i>`, up to 1000) and the next run tries it first; the tombstone is then saved as `IN_PROGRESS` with status `REFERENCES_LEFT`.
- **Places with no graph edge are cleaned the same way:** lineage's query urns, values of urn-typed structured properties, a deprecation's `replacement`, home page modules' asset lists, browse paths, and ownership's owners by ownership type. A referrer whose field holds a urn that nests one of the type is left, in `<store>Kept`, with the reason. Usage statistics' top users of the type are counted as skipped and don't stop the tombstone.
- **The type is removed from the entity-type lists of definitions:** structured property `entityTypes` and `typeQualifier.allowedTypes`, and lifecycle stage types' `entityTypes`. A definition is left, with the reason, when the type is a property's only allowed type, when an allowed value is a urn of the type, or when the definition is soft-deleted. Search templates are never edited, since an empty list there means every type; one that names the type is reported in `searchTemplateTypesKept`.
- **Schema catalog fields that no other lookup reads are checked too:** a field with a Stop rule skips the tombstone, with the page where an admin deletes the record, and the type's urns are removed from the other fields as each field's rule says.
- **A retired aspect's data is deleted:** every version of its rows in primary storage on urns of its entity type; its search fields from the type's Search V2, semantic and Search V3 documents, reindex and rollback copies included, by update-by-query; the graph edges its relationships made with the Elasticsearch/OpenSearch graph; its system metadata; and its timeseries index. A search field or relationship name another aspect of the same type still declares is kept (`searchFields.sharedKept`, `graphEdges.sharedKept`). Before that, a stored search filter on one of the aspect's own search fields skips the tombstone: saved views, form assignment filters and home page module filters are read.
- Record deletes and reference writes run on several writers at once, a page at a time, and every record is deleted before the first reference is removed. After the last batch, primary storage is counted again, and `count.rows.failed` holds the rows still there for the next run.

New settings (system-update):

- `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_WRITERS` (default `4`): how many writers delete records and remove references at once. Each pauses 100 ms between two of its reference writes. A value below 1 is treated as 1.

**What to do:**

- Before turning deletes on, run a report-only upgrade and read each tombstone's record: references the step would remove are listed under `wouldRemove`, `wouldDeleteAspect` and `wouldDeleteEntity`, and references an admin has to fix under the `STOP` stores.

### System update: a step that deletes the data of retired entity types, off by default

**Affected:** operators of `SystemUpdate` and `SystemUpdateNonBlocking`, and Kubernetes deployments that give the system-update job its own service account. Nothing is deleted until deletes are turned on and a release retires an entity type.

**Before:** data of a retired entity type or aspect stayed in every store.

**Now:**

- **Every `SystemUpdate` and `SystemUpdateNonBlocking` job records its release first**, with the tombstones it ships, in the `retiredCleanupHistory` aspect of the `dataHubUpgrade` entity. A release is the major.minor version; a hotfix belongs to its release. A version that can't be read, such as a dev build, is recorded but never counts. A rerun of the same version adds nothing, and the history keeps the last 50 entries.
- **`SystemUpdateNonBlocking` gains a last step, `DeleteRetiredEntities`.** On Kubernetes it deletes only in the separate `SystemUpdateNonBlocking` job, after the rollout; the combined `SystemUpdate` job only reports. The step is optional: when it fails, the upgrade logs that and carries on.
- **It deletes one release after the tombstone ships**, on an upgrade from a release that already had the tombstone, so a rollback to the previous release still finds its data. It waits on a rerun, a hotfix, a rollback, an unreadable version, or a history whose newest entry isn't the current version.
- **It reports what it doesn't delete**, once per release, in the tombstone's record: `cleanupStatus` is `WAITING`, `NEEDS_ADMIN`, `READY`, `DELETED` or `SETTLED`, with `release`, `cameFromRelease`, `deleteAfterRelease` and `notDeletedReason`. A full run that finds nothing, in a release later than the one that deleted, settles the tombstone, and later runs skip it. Report-only runs never settle.
- **On Kubernetes it waits for the previous version's pods to be gone:** the GMS, MCE consumer and MAE consumer Deployments (by the chart's `app.kubernetes.io/name` labels) must have finished rolling out, with every pod on the current template. It checks again before the first delete and before dropping indices. If it can't read Deployments or pods, nothing is deleted.
- **It deletes nothing while anything else references the type.** Before writing, it reads every stored policy (a resource filter, privilege constraint or the older `resources` fields that name the type), graph edges into the type from other types, and stored filters and type lists that name the type: saved views (the record also lists what uses each view: the global default view, users' default views and MCP servers), form assignment filters and metadata test definitions. Any of these skips the tombstone until an admin removes it. Policies are never edited, because removing a value can widen what a policy grants.
- **Records that exist only for entities of the type are deleted first**, each as the product deletes that kind: incidents on the type, assertions on it, and version sets of it. Schema fields of the type are deleted by urn from each store, with no delete hooks, since the entity service refuses their urns once the type is gone. A record also about an entity of another type is kept and skips the tombstone.
- **Then the type's own data:** every row of the type's urns in primary storage, every aspect and version, in batches without change log events; its documents in the Search V3 entity indices, its graph edges and its system metadata, by throttled delete-by-query tasks; then its own indices (its Search V2 entity index, semantic index and timeseries aspect indices). Lineage between two other entities that passed through an entity of the type keeps its edge: only its `via` is cleared. With a Neo4j graph the type's nodes and their relationships are deleted in batches.
- **Each tombstone's outcome is saved** as the `dataHubUpgradeResult` of `urn:li:dataHubUpgrade:delete-retired-entities-tombstone-<key>` (or `...-report-only-tombstone-<key>`), with `count.<store>.<found|deleted|skipped|failed>`, `<store>.level` and up to 20 samples per `STOP` store. The step also emits the `datahub.system_update.delete_retired_entities.items`, `.tombstones` and `.duration` metrics and one JSON log line per tombstone and per run.
- **Docker Compose runs the step in the combined `system-update` job**, after `docker compose up` has removed the previous version's containers. Don't run `system-update` on its own during an upgrade while a previous-version GMS keeps serving.
- The Elasticsearch 8 client now forwards `conflicts`, `refresh`, the batch size, slices, throttle and timeout of delete-by-query and update-by-query requests, as the OpenSearch client does.

New settings (system-update):

- `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_ENABLED` (default `false`): turns deletes on. Without it every tombstone runs report-only.
- `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_PAUSED_TOMBSTONES`, `..._IMMEDIATE_DELETE_TOMBSTONES`, `..._FORCE_RESCAN_TOMBSTONES` (default empty): comma-separated tombstones (`oldType` or `dataset.oldAspect`) to pause, to delete in the release that ships them without the wait, or to scan again even if settled (`all` for every one).
- `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_ROLLOUT_WAIT_SECONDS` (default `600`): how long to wait for the rollout.
- `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IN_COMBINED_JOB` (default `false`; the Docker Compose files set `true`): lets the combined job delete off Kubernetes.
- `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_PRIMARY_STORAGE_BATCH_SIZE` (default `500`), `..._SEARCH_DELETE_BATCH_SIZE` (default `1000`) and `..._SEARCH_DELETE_REQUESTS_PER_SECOND` (default `1000`).

**What to do:**

- On Kubernetes, give the system-update job's service account `list` on `pods` (core group), in addition to `get` and `list` on `deployments` (group `apps`). If the GMS Deployment's labels differ from the chart's, for example after a `nameOverride`, nothing is deleted.
- Before the first release that retires a name, ship a release that records the history, and roll back only to releases that record it.
- Turn deletes on with `SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_ENABLED=true` when you are ready; until then the step only reports.

### Retired entity types and aspects read as gone, and writes can't add them

**Affected:** deployments whose `entity-registry.yml` lists entity types or aspects under `retired`, and clients that write or delete data of a retired entity type or aspect. A registry with no `retired` section behaves as before.

**Before:** a retired name was read like any other name the registry doesn't know: it was left out only while `UNKNOWN_ENTITY_ASPECT_TOLERANCE_ENABLED` was on.

**Now:**

- **Reads:** retired names read as gone whatever the tolerance flags say. Searches leave retired entity types out, and a search or scroll that names only retired types returns nothing instead of searching every type. Batch reads, relationship and lineage results and GraphQL lists leave out urns of a retired type, or whose key nests one. In GraphQL a stored reference to a retired entity type maps to `OTHER`, structured property definitions leave retired types out of `entityTypes` and `typeQualifier.allowedTypes`, and an incident none of whose entities can be shown loads as missing instead of failing the query. The v2 timeseries endpoint answers a retired aspect with a 400, not a 500.
- **Writes keep, but can't add, references to a retired entity type.** References the request leaves out are kept, since reads drop them. A write that adds a urn of a retired type, or a urn that nests one, to any aspect is a validation error: 400 on OpenAPI, a `BAD_REQUEST` error on GraphQL, and 422 on Rest.li. The same applies to entity type names and urns in policy criteria and the legacy `resources` fields, to structured property definitions (`entityTypes`, `typeQualifier.allowedTypes`, urn `allowedValues`), and to urn-typed structured property values. Timeseries aspects have no stored value to keep a reference from, so any urn of a retired type in one is rejected.
- **Deletes of a retired name through the API fail** instead of succeeding without deleting anything: OpenAPI `DELETE` answers 400, and the Rest.li `delete` action and an `ingestProposal` with change type `DELETE` answer 422. An OpenAPI entity delete whose `aspects` list names a retired aspect fails as a whole.
- **Consumers and indexing skip retired names:** the metadata change consumers (Kafka and Postgres queue), CDC processing, search and graph indexing and restore indices skip data that names a retired entity type or aspect. A skipped proposal isn't sent to the failure topic. The incidents summary hook skips an entity of a retired type and still updates the record's other entities.
- **Metrics:** skips are still counted in the `unknown_to_registry_skipped` JMX counter, which now also counts retired names, and are also exported as `unknown_to_registry_skipped_total` with a `site` tag and a `reason` tag: `retired` for a retired name, `unknown` for anything else.
- **Search V3 index builds:** the shared V3 mapping keeps a retired aspect's mapping until the index is rebuilt for another reason. Retiring a name doesn't start a reindex; removing one without a tombstone still does.
- A separate write path lets system code inside GMS or the system update job remove stored references to retired entity types, reading the aspect as stored and writing it back only if no other write changed it in between. API requests, the metadata change consumers and user sessions can't use it.

**What to do:** stop writing data of a retired entity type or aspect. To alert on unknown data outside a rollback, alert on `unknown_to_registry_skipped_total{reason="unknown"}`; skips with `reason="retired"` are expected while producers still send a retired name.

### Entity registry: retired entity types and aspects

**Affected:** deployments with plugin entity registries, custom `EntityRegistry` implementations, and developers who remove an entity type or aspect from `entity-registry.yml`.

**Before:** an entity type or aspect could be removed from the registry without a record of it, and a later change could reuse its name.

**Now:**

- `entity-registry.yml`, and a plugin's `entity-registry.yaml`, can have a `retired:` section with `entities` and `aspects` tombstones. The core registry and each plugin merge their lists, and GMS refuses to start when a plugin still defines a name another registry retired.
- Custom `EntityRegistry` implementations must implement `getRetiredNames()`. Return `RetiredNames.EMPTY` if the registry retires nothing.
- `./gradlew :entity-registry:checkRegistryRemovals` compares the core `entity-registry.yml` with the merge base; plugin registry files aren't checked. It fails when an entity type or aspect is removed without a tombstone, a tombstone is removed, a protected name is retired, or a registered entity type or aspect reuses a retired name. It also fails when a bootstrap MCP template or a GraphQL `@aspectMapping` still names a retired entity type or aspect. On a pull request into a release or hotfix branch it also fails when the change adds a tombstone the branch doesn't have, so a tombstone first ships in a release and not in a hotfix of one.
- `./gradlew :entity-registry:retiredAspectTombstone -Pentity=dataset -Paspect=oldAspect` prints an aspect's tombstone entry, with the search fields and relationships its annotations write. It reads the core `entity-registry.yml` only: for an aspect a plugin registry adds, write the entry by hand. Run it before you remove the aspect and delete its PDL. Fields that code writes by aspect name, outside its annotations (`structuredProperties`, `semanticContent`), aren't listed: add them by hand if you retire one of these.

**What to do:**

- Don't add `retired:` to a plugin file until every GMS that reads it, including the release you might roll back to, is this release or newer. An older release doesn't know the key and fails to load the file; with `ignoreFailureWhenLoadingRegistry: false` that GMS doesn't start. The core `entity-registry.yml` is safe: each GMS reads the copy in its own jar.
- Add `getRetiredNames()` to any custom `EntityRegistry`.

### Ingestion: execution requests without an ingestion source now require Manage Metadata Ingestion ([#22692](https://github.com/datahub-project/datahub/pull/22692))

**Affected:** API clients that submit `RUN_INGEST`, `TEST_CONNECTION`, or `PROBE_SOURCE` `dataHubExecutionRequestInput` aspects without a `source.ingestionSource` URN, users who run the `createTestConnectionRequest` GraphQL mutation using `EDIT_ENTITY` + `DELETE_ENTITY` on ingestion sources without the `Manage Metadata Ingestion` (`MANAGE_INGESTION`) platform privilege, and API clients that PATCH `dataHubExecutionRequestInput` or `dataHubIngestionSourceInfo`. Standard UI ingestion runs, scheduled runs, and CLI reporting are unchanged.

**Before:** `ExecuteIngestionAuthValidator` only checked execution permissions when `source.ingestionSource` was set, and did not verify that `source.ingestionSource` named a `dataHubIngestionSource` entity.

**Now:**

- Submitting a `RUN_INGEST`, `TEST_CONNECTION`, or `PROBE_SOURCE` execution request without `source.ingestionSource` requires the `Manage Metadata Ingestion` (`MANAGE_INGESTION`) platform privilege.
- The `createTestConnectionRequest` GraphQL mutation requires the same privilege.
- When `source.ingestionSource` is set, it must be a `dataHubIngestionSource` URN.
- PATCH writes to `dataHubExecutionRequestInput` and `dataHubIngestionSourceInfo` are rejected, except from the system user. These aspects must be written whole.

**What to do:** grant the `Manage Metadata Ingestion` platform privilege to any user or service account that submits ad-hoc recipe, test-connection, or probe execution requests without an ingestion source, or reference a `dataHubIngestionSource` URN that the caller is authorized to execute. Replace PATCH writes to these two aspects with an UPSERT of the full aspect.

### Rest.li `runs`: `describe` omits unauthorized rows and `list` requires entity read access ([#22693](https://github.com/datahub-project/datahub/pull/22693))

- **Affected:** callers of `POST /runs?action=describe` and `POST /runs?action=list` (including `datahub ingest list-runs` and `datahub ingest show`).
- **Before:** `list` had no authorization check, and `describe` checked only generic entity read access before returning every row and aspect in the run.
- **Now:** `list` requires generic entity read access (returning `403` when denied). `describe` filters every row against entity read authorization, query SQL aspect restrictions, and sensitive-aspect rules for both `includeAspect=true` and `includeAspect=false`; pages may contain fewer than `count` rows when rows are omitted.
- **What to do:** ensure callers using `list` or `describe` hold entity read access and any entity-specific or aspect-specific privileges required for the rows they need to inspect.

### Upgrade jobs: silent database reads and slow RestoreIndices queries now fail ([#22659](https://github.com/datahub-project/datahub/pull/22659))

**Affected:** `datahub-upgrade` jobs with a database statement that runs for over an hour, and `RestoreIndices` runs with a batch query that takes over 30 minutes. SqlSetup is not affected. New database connections on GMS, the MCE consumer and upgrade jobs are also affected if they take more than 10 seconds to open.

**Before:** there was no limit on how long a job waited, so a dropped connection could hang it forever.

**Now:**

- In upgrade jobs, a database read fails after 3600 seconds without data (`EBEAN_SOCKET_TIMEOUT_SECONDS`). On GMS and the MCE consumer this stays off unless you set it.
- `RestoreIndices` cancels a batch query after 1800 seconds (`queryTimeoutSeconds`) and ends with FAILED.
- Opening a connection fails after 10 seconds (`EBEAN_CONNECT_TIMEOUT_SECONDS`).

**What to do:** nothing in most cases. If you have slower statements, raise the matching setting, or set it to `0` to remove the limit. `connectTimeout` and `socketTimeout` in your JDBC URL still take precedence. To resume a failed restore, see [Search and Graph Reindexing](./restore-indices.md#timeouts).

### SQL parsing: queries nested more than 200 levels deep are no longer parsed ([#22568](https://github.com/datahub-project/datahub/pull/22568))

- **Affected:** ingestion of queries or views nested more than 200 levels deep. Brackets, subqueries, `CASE` expressions, chained prefix operators such as `NOT`, and joins still waiting for their `ON` all count.
- **Before:** these queries could crash the ingestion process, depending on how deep they were and on the platform. Some were parsed and got lineage.
- **Now:** they are reported as a parse failure and get no lineage. The rest of the run continues.
- **Action:** if you lose lineage you need from such a query, set the `DATAHUB_SQL_PARSE_MAX_NESTING_DEPTH` environment variable to a higher limit. `0` removes the limit, and with it the protection from crashes.

### Frontend: disabling every login method no longer logs visitors in as admin ([#22613](https://github.com/datahub-project/datahub/pull/22613))

**Affected:** deployments that set both `AUTH_JAAS_ENABLED=false` and `AUTH_NATIVE_ENABLED=false` on the frontend and do not have OIDC SSO enabled. Deployments with at least one of these login methods enabled are unchanged.

**Before:** when all of them were off, every visitor was automatically logged in as the default `datahub` admin user.

**Now:** visitors without a session are sent to the login page with the error `No authentication mechanism is enabled on the server`, and are not logged in.

**What to do:**

- Enable a login method: configure OIDC SSO, or stop disabling JAAS or native authentication.
- For local development only, set `AUTH_FALLBACK_ENABLED=true` on the frontend to restore the automatic admin login. Do not set it on a shared deployment: anyone who can reach the site becomes an admin.

### Search V3: split column names (`qualifiedName_1` / `name_1`) and opt-in column search ([#22469](https://github.com/datahub-project/datahub/pull/22469))

**Affected:** deployments running Search V3 that filter, facet, or search on `fieldPaths`, or have wide schemas. Search V2/V2.5 mappings, documents, queries, and graph edges are unchanged.

**Before:** Search V3 indexed raw schema field paths (including v2 `[version=2.0].[type=...].[key=...]` wrappers) in `fieldPaths`, capped at `SEARCH_DOCUMENT_MAX_ARRAY_LENGTH`, and copied them into `name_1`. Columns were not in the default Search V3 query (`v3.queryByDefault` was unset), and still are not.

**Now:**

- On Search V3, column names are split into `qualifiedName_1` (full clean column paths such as `address.city`, with v1 paths kept as written) and `name_1` (deduplicated leaf column names such as `city` projected into `_aspects.<aspect>.fieldPaths__leaf_name`, plus `fieldLabels`). Top-level columns appear in both fields. Both `fieldPaths` and `fieldDescriptions` leave `v3.queryByDefault` unset, so default interactive search (`searchLight`) does not search columns; opt in with `searchFlags.searchTemplate = urn:li:searchTemplate:searchColumns` (which matches both `name_1` and `qualifiedName_1`, including for `/q` queries via `structured-columns` and `structuredExact-columns`).
- `SEARCH_DOCUMENT_MAX_COLUMNS` (defaulting to `SEARCH_DOCUMENT_MAX_ARRAY_LENGTH`, `1000`) caps the number of distinct clean full paths indexed per `SchemaFieldPath` aspect (`schemaMetadata`, `apiSignature`, `inputFields`); leaf names are deduplicated separately in `_aspects.<aspect>.fieldPaths__leaf_name`.
- `fieldPaths` resolves to `qualifiedName_1` for filters, facets, and `/q`. Filtering on `"city"` no longer matches `"address.city"` (use `name_1` for leaf matching). V3 `EQUAL`, `IEQUAL`, and `IN` filters on `fieldPaths` still accept both raw v2 paths and clean paths so saved filters keep working before and after the reindex; `CONTAIN`, `START_WITH`, `END_WITH`, and regex filters are not rewritten and need clean paths. Facets on `fieldPaths` return clean full paths only.
- **Existing Search V3 indexes must be reindexed. This release does not do it for you.** Moving `fieldPaths` to `qualifiedName_1` and adding `_aspects.<aspect>.fieldPaths__leaf_name` is a mapping change, and leaf names only exist once a document is written again from its source aspect. Until then, existing documents keep raw paths and have no leaf names.

**What to do:**

- Upgrade all MAE consumers first, so an old consumer does not write documents without leaf names.
- Rebuild existing Search V3 indexes with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`, which rebuilds **every index with a pending mapping change**, then re-index `schemaMetadata`, `apiSignature`, and `inputFields` from the database (see [Search and Graph Reindexing](./restore-indices.md)). A mapping rebuild alone copies the old documents and cannot create leaf names.
- Rewrite any saved `fieldPaths` substring, prefix, suffix, or regex filters that matched raw v2 path markers (`[version=2.0]`, `[type=...]`, `[key=...]`) to use clean paths, and use `name_1` if you want leaf-only filtering on nested columns.

### Search V3: a dataset's key no longer counts as its name ([#22493](https://github.com/datahub-project/datahub/pull/22493))

**Affected:** deployments that read from Search V3 and have datasets without
`datasetProperties.name`. Search V2 does not change.

**Before:** the name in the dataset URN was indexed as both the dataset's id and its name.

**Now:** it is indexed as the id only. A dataset without `datasetProperties.name` has no name in
search, so:

- Search and autocomplete find it by its key only, so it can rank below a dataset whose name has just
  some of the words. With `SEARCH_V3_TEMPLATES_ENABLED=false`, search does not match the start of a
  word in the key.
- Sorting by name puts it last in both directions.

Datasets that have a name can also rank lower than before against other entity types, because a word
in both the name and the key no longer counts twice.

**Action:** have ingestion send `datasetProperties.name`. Existing Search V3 indices need a reindex to
pick up this change.

### Hard delete: deleting a form can fail on assets that keep it ([#22465](https://github.com/datahub-project/datahub/pull/22465))

- **Affected:** deployments with `RELIABLE_HARD_DELETE_ENABLED` (`featureFlags.reliableHardDelete`) on, for form deletes; deployments on pgQueue, for async writes; and every deployment, for post-commit side effects.
- **Form deletes:** hard-deleting a form can now fail where it used to succeed. Each asset's `forms` aspect gets a patch that removes only the deleted form and its verification, applied to the aspect as stored, so a form completed or assigned to that asset meanwhile is kept; an asset with no `forms` aspect is skipped. If some assets reject the patch, the delete still cleans the other assets and then fails with a validation error (422 on Rest.li). A missing privilege (403) on an asset ends the cleanup at once. Before, those assets were logged and kept the deleted form while the delete reported success. A failed precondition (412) on an asset now also ends the cleanup at once, instead of being counted with the assets that rejected the patch. If the form is created again while its cleanup runs, each asset checks the primary database for the form just before its patch; once the form is found, that asset and all remaining ones keep it and the search for assets stops. Deleting a form in the UI runs this cleanup in the background and only logs the failure.
- **pgQueue:** an async write that could not be enqueued now fails the call instead of being dropped.
- **Post-commit side effects:** when the async write of a side effect (an aspect that another write causes) cannot be produced, the call still succeeds, because the write that caused it is already committed. Before, the call failed and the remaining side effects were skipped. The failure is logged at ERROR with the urn and aspect of every side effect in the failed batch, and counted per side effect in the `post_commit_side_effect_produce_failed` metric. A failed side-effect delete is counted in `post_commit_side_effect_delete_failed`.
- **Action:** to remove a deleted form from the assets that kept it, run `datahub delete references --urn <form-urn>` once they accept the change. It finds those assets by search, so it works after the form itself is gone, including after a delete from the UI. Side effects that were not produced are not replayed: the ERROR log names each urn and aspect to check.

### Forms: a PATCH to `forms` addresses entries by form urn

**Affected:** any client that sends a PATCH to the `forms` aspect. This applies to every deployment, whatever `RELIABLE_HARD_DELETE_ENABLED` is set to.

**Before:** `forms` had no patch template, so a PATCH was applied as a plain JSON patch and addressed entries by their index in `incompleteForms`/`completedForms`.

**Now:** `forms` has a patch template. A PATCH addresses entries by form urn (`/forms/<urn>`, `/verifications/<urn>`), not by array index. A patch sent in the generic envelope with `"forceGenericPatch": true` (or with `arrayPrimaryKeys`) still skips the template and is applied as a plain JSON patch. Any other patch that addresses `/incompleteForms` or `/completedForms` is rejected with an error instead of being applied.

**Action:** clients that send index-path patches to `forms` should send the whole aspect, use `FormsPatchBuilder` (Java only), or wrap the patch as `{"patch": [...], "forceGenericPatch": true}`.

### Search V3: two-character words are searchable ([#22492](https://github.com/datahub-project/datahub/pull/22492))

**Affected:** deployments using Search V3. Search V2 is unchanged.

**Now:**

- **Two-character words:** every Search V3 field keeps words of at least 2 characters, so `Q4` or `db` finds names, descriptions and document bodies that contain them. The new `ELASTICSEARCH_ENTITY_INDEX_V3_MIN_TOKEN_LENGTH` (default 2) sets this, and `ELASTICSEARCH_MIN_SEARCH_FILTER_LENGTH` now applies to Search V2 only. Set it to 3 to keep dropping two-character words. Single characters and stop words, such as `IT`, are still dropped.
- **Identifiers:** a two-character part of an identifier now matches like a longer part does. `customer_id` still ranks a table of that name first, but its results and facet counts now also include other tables with an `id` part, such as `glue_id`.
- **Advanced (`/q`) queries:** a two-character word is now required or excluded like any other word. `revenue AND q4` no longer matches a table that lacks `q4`, and `revenue AND NOT q4` no longer returns one that has it.
- **Quoted phrases:** a phrase in a `/q` query ignores synonyms, so `"db.sales.orders_daily"` does not match `database.sales.orders_daily` or `db.sales.orders_hourly`.

**Action:** Search V3 indices must be reindexed, which system-update does on upgrade. An index keeps its previous behavior until then.

### Search V3: reconciled `@Searchable` annotations and field mappings

**Affected:** deployments using Search V3, and any custom entity models that reuse the field names listed below. Search V2 mappings, filters, and default search fields are unchanged.

**Now:**

- **Aspect-level `copy_to`:** Search V3 copies opted-in fields into `other` from `_aspects.<aspect>.<field>` instead of the shared document root, so opting one entity's field into free text no longer exposes fields of the same name on other entities.
- **Enums, types, states, and statuses removed from unqualified free text:** `AssertionResult.type`, `IncidentInfo.type`, `DataHubConnectionDetails.type`, `DataHubViewInfo.type`, `PostInfo.type`, `IncidentStatus.state`, `IncidentStatus.stage`, `DataContractStatus.state`, `DataProcessInstanceRunEvent.status`, `DatasetAssertionInfo.scope`, `DatasetAssertionInfo.aggregation`, `FreshnessAssertionInfo.scheduleType`, `IncidentSource.type`, `MLModelDeploymentProperties.status`, and `QueryProperties.source` are no longer matched by unqualified Search V3 queries. Explicit filters and fielded queries on those fields continue to work. `MLModelProperties.type` and `ERModelRelationshipProperties.source` remain searchable in free text via `copyToOther`.
- **Glossary relationships filter independently:** `isRelatedTerms`, `hasRelatedTerms`, `values`, and `relatedTerms` on `GlossaryRelatedTerms` now use their own Search V3 URN fields instead of sharing `glossaryTerms` and setting `hasGlossaryTerms`.
- **URN and date mappings corrected:**
  - `MetricInfo.semanticModel`, `StructuredPropertyDefinition.allowedPlatforms`, and `ERModelRelationshipProperties.destination` copy their parsed entity or platform name into `other` instead of indexing raw URNs as text.
  - `StructuredPropertyDefinition.entityTypes`, `InviteToken.role`, `PostInfo.target`, `VersionSetProperties.latest`, `DataProcessInstanceRelationships.parentTemplate`, `DataProcessInstanceRelationships.parentInstance`, `DataHubActorFilter.roles`, `IncidentInfo.entities`, and `SchemaFieldInfo.schemaFieldAliases` are mapped as exact URN fields (`<field>_urn`) and are no longer matched in unqualified free text.
  - `IncidentInfo.startedAt` is mapped as a `date` field on Search V3 so date range filters and sorts work.
- **Document curated text and write-time stamps:** `SemanticText.text` (`semanticText`) now feeds the `text` shared label (weight 1.0) instead of `other` (weight 0.5). `lastModifiedSettings` on `StructuredPropertySettings` and `DocumentSettings` is disabled on Search V3 (use `_system.modified.time`).

**Custom models:** The following field names changed their Search V3 root type: `entity`, `entityTypes`, `allowedPlatforms`, `role`, `target`, `latest`, `parentTemplate`, `parentInstance`, `destination` (now URN via `v3.mappings`), `startedAt` (now `DATETIME`), and `isRelatedTerms`, `hasRelatedTerms`, `values`, `relatedTerms` (now `"fieldType": "URN"` without explicit `v3.mappings`). If a custom entity model declares any of these `fieldName`s with a different Search V3 root type — for example, `"fieldType": "URN"` alone where OSS uses `"v3": { "mappings": [{ "type": "URN" }] }`, or vice versa — Search V3 mapping or `SearchFieldResolver` startup will fail until the custom model's annotation is aligned.

**Action:** Search V3 indices must be reindexed (and `restore-indices` run for existing documents that need newly projected `__urn_name` fields such as `allowedPlatforms` or `destination`).

### Search V3: a typed path or ID finds its asset ([#22537](https://github.com/datahub-project/datahub/pull/22537))

**Affected:** deployments that read from Search V3. Search V2 does not change. With `SEARCH_V3_TEMPLATES_ENABLED=false`, only autocomplete changes.

**Now:** the shipped search templates match the ID of an asset, such as the path of a dataset, for every asset type.

- **A path, or part of one, finds its dataset.** `adopted_db.pet_area.tbl_7` finds that dataset first, with dots or with spaces. The start of a path, such as `adopted_db.pet_ar`, and a quoted path work too. A few letters from the middle of a word in the path do not.
- **Default ranking changes.** An exact name counts twice as much as before. A match on an ID counts less than one on a name, except when you type a whole path. The words of a longer query that are split between a name and a path count together, so `pet_area orders` finds the table `orders` of the schema `pet_area`.
- **Autocomplete suggests an exact name first, and suggests assets of every type by their ID**, below those whose name starts with the typed text. It uses the ID when the typed text has several words or looks like an ID, with a `.`, `_`, `-` or `/`, or a letter next to a digit. One plain word suggests an asset by its ID only when the asset has no name.

**What to do:** nothing, unless you store a search template with its own copy of a shipped query. Then copy the new clauses on `id` from the shipped `fulltext`, `light`, `exact`, `structured`, and `autocomplete` templates. Without them, a quoted path finds nothing through your template.

### dbt: runs that can't read part of the project now fail ([#21994](https://github.com/datahub-project/datahub/pull/21994))

- **Affected:** every dbt Core and dbt Cloud recipe. The new failures fire whether or not stateful ingestion is on.
- **Now:** these runs fail, and nothing is soft-deleted in them:
  - a failed dbt Cloud node-type query;
  - a missing catalog when `only_include_if_in_catalog` is set. A single-project recipe without `catalog_path` is now also rejected when the config is parsed;
  - dbt Cloud semantic models or metrics that can't be read because no environment could be resolved. Set `environment_id`, or `entities_enabled.semantic_models: NO` if you don't use the semantic layer.
- **Unchanged:** failures to parse or emit a single node or metric stay warnings.

### Snowflake: no more synthetic stored-procedure lineage ([#22127](https://github.com/datahub-project/datahub/pull/22127))

**Affected:** Snowflake ingestion with lineage, queries, usage statistics or operations enabled, for accounts that run stored procedures.

**Before:** for each table a procedure wrote, the source emitted a `CALL <procedure>` Query entity listing every table the whole procedure read as an upstream. That invented edges between tables the procedure never connected, and made a table its own upstream when a procedure both wrote and read it.

**Now:** these `CALL` Query entities and the procedure-wide lineage they carried are no longer emitted. Table lineage from the statements a procedure runs is unchanged: each statement is still ingested as its own query, with its own upstreams. Tables a procedure only reads without writing them anywhere (such as a control table queried for a watermark) are no longer shown as upstreams of the procedure's outputs. The same goes when a procedure reads rows in one statement and writes them in another, passing them through variables, a cursor, its own code, `RESULT_SCAN` or a stage, because no statement links the two tables. Tables written with pandas from a Snowpark procedure still get the tables read before them as upstreams, on a best-effort basis (see the [Snowflake source limitations](https://docs.datahub.com/docs/generated/ingestion/sources/snowflake#limitations)). The `CALL` text also no longer appears in usage statistics' top queries, no extra operation is recorded on each output at the time of the `CALL`, and the `stored_proc_lineage` section of the ingestion report is replaced by two counters, `num_stored_proc_calls` and `num_stored_proc_pandas_writes_linked`.

Separately, writes that name their tables through `IDENTIFIER(...)`, inside or outside procedures, now get one Query entity per combination of tables. They used to share one, so a table could show the upstreams of a different write.

**What to do:**

- The invented edges are replaced the next time a run emits lineage for the table, that is, when a statement that reads from another table writes to it within the ingestion window. A table written only without a source table, for example by `INSERT ... VALUES`, gets no new lineage, so its old edges stay until you remove them yourself. With `incremental_lineage: true`, lineage is only ever added, so the old edges stay on every table until you remove them.
- `CALL` Query entities that were already ingested are not deleted, and neither are the shared Query entities of `IDENTIFIER(...)` writes: stale-entity removal does not cover Query entities. Delete them if you want them gone.
- If you reuse a saved local audit-log file between runs, delete it before the first run on this version. A file saved by an earlier version cannot be read.

### Search templates: named word lists, and Mustache tags no longer call Java methods ([#22183](https://github.com/datahub-project/datahub/pull/22183))

Search templates can define named word lists (`lists`) that query synonyms
(`normalization.synonymLists`), ranking signals (`keywordMatch.valuesList` and
`excludedValuesList`) and template bodies (`lists` and `listsJson`) read by name. See the
[Search V3 design](../developers/search-v3-design.md#word-lists). Nothing shipped uses them.

Two things change for custom templates:

- A tag in a template body now reads a value only as a map key, a list or a scalar. A tag that
  named a Java method or field of a value, such as `{{#query}}{{&trim}}{{/query}}` or
  `{{names.size}}`, now renders nothing. The shipped templates don't use any.
- **Rollback:** a release before this one ignores `lists`, `synonymLists` and the `*List`
  `keywordMatch` fields without an error. A template's synonym lines stop applying, a
  `normalization` section that set only `synonymLists` is read as empty and drops the
  parent's normalization settings, and a body that reads `listsJson` renders empty and fails its
  searches.

**Action:** before rolling back to an earlier release, remove `lists`, `synonymLists` and
`valuesList`/`excludedValuesList` from your custom templates, or switch them back to inline
words. If a custom template body names a Java method or field of a value, rewrite it to read
context values only.

### Ingestion: no fallback browse path for entities a source only references ([#20801](https://github.com/datahub-project/datahub/pull/20801))

**Before:** ingestion gave root containers, and data pipelines and tasks when a platform instance
is set, a default browse path built from the running source's platform, even when that source only
referenced an entity another source owns. That path could replace the owning source's path.

**Now:** a source that sends an entity only as a reference (`is_primary_source=False`) no longer
gives it this default path. The SQS and SNS sources now write the path for the Lambda, EventBridge
and EventBridge Pipes region containers they share, under each container's own platform instance.

**Action:** nothing for built-in sources. A custom source that marks entities it owns as
`is_primary_source=False` must write their `browsePathsV2` itself, or they move to the "Default"
folder. The ingestion report counts these entities in `num_fallback_skipped_non_primary`.

### Invite links now expire ([#22306](https://github.com/datahub-project/datahub/pull/22306))

**Affected:** anyone who shares invite links (Settings > Users & Groups > Invite Users).

Invite links used to work until an admin generated a new one. They now expire 7 days after
they are created. Opening the Invite Users dialog after a link has expired shows a new link.

Links created before this release have no expiry of their own. They keep working for 7 days
after they were created, so a link older than that stops working when you upgrade. Share a
new link from the Invite Users dialog.

Both periods can be changed on `datahub-gms`, in milliseconds: `INVITE_TOKEN_TTL_MS` for new
links and `INVITE_TOKEN_LEGACY_GRACE_PERIOD_MS` for links created before this release.

Invite and password-reset links now carry the token after `#` instead of `?`
(`/signup#invite_token=…`, `/reset#reset_token=…`), so browsers do not send it to the server
or record it in access logs. Links in the old form still work.

### Entity APIs: connections, retention and upgrade entities need platform privileges

**Affected:** API clients that read or write `dataHubConnection`, `dataHubRetention` or `dataHubUpgrade` entities through the OpenAPI, Rest.li or GraphQL `patchEntity` entity APIs with a user token.

**Before:** these entities used the default entity privileges, so **View Entity Page** or **Edit Entity** was enough.

**Now:** `dataHubConnection` needs **Manage Connections** to create, read, update or delete, matching the GraphQL connection APIs. `dataHubRetention` and `dataHubUpgrade` need **Manage System Operations**. Existence checks are unchanged. GMS and system-update run as the system actor and are not affected. The default Admin role has **Manage System Operations** but not **Manage Connections**, which the GraphQL connection APIs already required.

**Action:** grant **Manage Connections** to any principal, Admins included, that reads or writes connections through the entity APIs, and **Manage System Operations** to any non-admin principal that manages retention or upgrade entities through them.

### Power BI: M-Query lineage modules moved to a shared package ([#18610](https://github.com/datahub-project/datahub/pull/18610))

**Affected:** only custom Python code that imports DataHub's M-Query parsing modules
directly, from `datahub.ingestion.source.powerbi.m_query`. Power BI recipes and ingestion
output do not change.

The M-Query lineage engine now lives in `datahub.ingestion.source.common.m_query` so that
other connectors can use it. The old module paths still work but log a deprecation
warning, and will be removed in a future release. They expose only what the moved
modules define: Power BI classes such as `PowerBiDashboardSourceConfig`, `Constant` or
`Table`, which the old modules happened to import, must be imported from
`datahub.ingestion.source.powerbi` instead.

**Action:** replace `datahub.ingestion.source.powerbi.m_query` with
`datahub.ingestion.source.common.m_query` in your imports.

### Power BI: Shared semantic models stay in their owning workspace ([#22288](https://github.com/datahub-project/datahub/pull/22288))

**Before:** A report or dashboard tile that used a semantic model from another workspace could
place the model or its tables in the report or dashboard's workspace.

**Now:** Semantic model containers and table browse paths use the model's owning workspace.
Tables also use the owning workspace as their container when semantic model grouping is off.
`profile_pattern` is matched against the owning workspace's name, and DirectLake lineage is
resolved in the owning workspace. Entity URNs do not change.

**Action:** Rerun Power BI ingestion to correct workspace placement. If a `profile_pattern` named
the consuming workspace for a shared model, change it to the owning workspace.

### Azure Data Factory and Power BI: Databricks metastore setting removed ([#22290](https://github.com/datahub-project/datahub/pull/22290))

**(Ingestion / Azure Data Factory, Power BI)**

Unity Catalog's `include_metastore` has been deprecated since 0.13.0 and is removed in
[#22282](https://github.com/datahub-project/datahub/pull/22282). The `metastore` setting in Azure
Data Factory and Power BI only existed to match the URNs of Unity Catalog recipes with
`include_metastore: true`, so it is removed too, for consistency. Upgrade your Unity Catalog and
Azure Data Factory or Power BI recipes together.

- **Recipes that don't set `metastore`:** no change.
- **Recipes that set `metastore`:** the setting is ignored, with a warning that names the linked
  service or server. Unlike Unity Catalog's `include_metastore: true`, it does not fail the run. It took the metastore
  name, with spaces replaced by underscores, and only matched Unity Catalog recipes with
  `include_metastore: true`. Those Unity Catalog recipes now have to drop the flag (#22282), and
  their URNs become `catalog.schema.table` under their configured platform instance. Once both
  sides re-run, lineage matches again, provided both use the same platform instance:
  - **Azure Data Factory:** the platform instance is no longer derived from the workspace URL
    (such as `adb-1234567890123456`). If the Unity Catalog recipe sets `platform_instance`, set the
    same value in `platform_instance_map` for that linked service.
  - **Power BI:** keep `platform_instance` in the `server_to_platform_instance` entry equal to the
    Unity Catalog recipe's.
  - **Azure Data Factory:** the per-pair sibling DataJobs for Databricks tables get new URNs. With
    stateful ingestion the old ones are removed; without it they stay as duplicates.
- **Azure Analysis Services:** `metastore` in a `server_to_platform_instance` entry is ignored the
  same way, with a warning. Azure Analysis Services is new in this release, so no existing recipes
  are affected.
- **Python code:** `DataBricksPlatformDetail` is removed, including its re-export from
  `datahub.ingestion.source.powerbi.config`. Code that imports it must drop that import; Databricks
  entries are plain `PlatformDetail`.

### Unity Catalog: notebook browse paths and ML platform instance ([#22283](https://github.com/datahub-project/datahub/pull/22283))

**(Ingestion / Databricks Unity Catalog)**

- Notebooks are now browsed by the folders that hold them, under the platform instance when one is
  set, such as `my_instance / Users / someone / etl`. They used to sit directly under the platform
  instance, or at the top level when none was set. Browse paths include the platform instance only
  when `generate_browse_path_v2` is on, which is the default.
- ML model groups and versions now report the configured `platform_instance` (or none) in their
  platform instance aspect, instead of their schema name. Their URNs do not change.

### Unity Catalog: `include_metastore`, `workspace_name` and `ingest_data_platform_instance_aspect` removed ([#22282](https://github.com/datahub-project/datahub/pull/22282))

**(Ingestion / Databricks Unity Catalog)**

- **`include_metastore`:** a recipe that sets it to `false` only gets a warning, and its URNs
  do not change. A recipe that sets it to `true` now fails validation. Once you remove it from
  such a recipe, every Databricks URN changes: no workspace-name platform instance, no metastore
  prefix in dataset names (the metastore name with spaces replaced by underscores, not its UUID),
  and no metastore container. With stateful ingestion the new
  entities replace the old ones, and the old ones (with any metadata added in the UI) are
  soft-deleted. If `fail_safe_threshold` stops the run, raise it for that one run. No setting
  reproduces the old URNs. Set `platform_instance` if you ingest several metastores; workspaces
  that share a metastore must use the same `platform_instance`, or every table gets two URNs.
- **`workspace_name`:** removed; it only applied with `include_metastore`. The recipe still
  loads, with a warning.
- **`ingest_data_platform_instance_aspect`:** removed. Tables, views and notebooks now always
  carry the platform instance aspect. The recipe still loads, with a warning.
- **Python SDK:** `MetastoreKey`, `CatalogKeyWithMetastore`, `UnitySchemaKeyWithMetastore` and
  `UnityVolumeKeyWithMetastore` are removed from `datahub.emitter.mcp_builder`.

### Home page Platforms module counts only default search types ([#21385](https://github.com/datahub-project/datahub/pull/21385))

**Before:** the home page Platforms module counted assets of a fixed list of entity types, whether
or not default search returns them. A platform tile could show assets that the search it opens
could not find, and assets of types missing from the list, such as repositories or metrics,
were not counted.

**Now:** the module counts every entity type that has a platform and is in default search
(`elasticsearch.search.defaultEntityTypes`), so a tile's count matches what clicking it finds. With
the default configuration this adds API, Metric and Semantic Model assets. Documents are not
counted yet: search shows only published documents, and the count does not apply that filter.
Types added with `SEARCH_DEFAULT_ENTITY_TYPES_ADD`, such as `repository` or `aiAgent`, are counted
too. Types removed with `SEARCH_DEFAULT_ENTITY_TYPES_REMOVE`, such as `container`, no longer count,
and a platform with only those assets no longer appears.

**Action:** none for the default configuration. If you removed a type from default search and
want its assets counted in Platforms tiles, keep it in default search.

### Python SDK: `MetadataChangeEvent` APIs are deprecated ([#21607](https://github.com/datahub-project/datahub/pull/21607))

Only affects custom Python code (custom sources, transformers, scripts and tests) that builds or sends `MetadataChangeEvent` (MCE) objects; recipes that use only built-in sources need no change. Every remaining way to build, emit, write, read or accept an MCE in the Python SDK is deprecated and will be removed no earlier than June 2027. Most of them now emit a `DataHubDeprecationWarning`, logged once per process (the recipe key and CLI flag below warn in their own way, and the constants and type hints do not warn); a custom source that builds MCEs gets one message for building them and one for `MetadataWorkUnit(mce=...)`, however many MCEs it yields. **Action:** use `MetadataChangeProposalWrapper` (MCP) instead; `datahub.emitter.mcp_builder.mcps_from_mce` converts an existing MCE while you migrate, but it takes an MCE, so it is removed with the other MCE APIs.

- Building `MetadataChangeEventClass` (`MetadataChangeEvent`) directly: build one `MetadataChangeProposalWrapper` per aspect. `MetadataChangeEventClass` is removed together with the snapshot classes it carries, which do not warn on their own: `ChartSnapshotClass`, `CorpGroupSnapshotClass`, `CorpUserSnapshotClass`, `DashboardSnapshotClass`, `DataFlowSnapshotClass`, `DataJobSnapshotClass`, `DatasetSnapshotClass`, `DataProcessSnapshotClass`, `DataPlatformSnapshotClass`, `MLModelSnapshotClass`, `MLPrimaryKeySnapshotClass`, `MLFeatureSnapshotClass`, `MLFeatureTableSnapshotClass`, `MLModelDeploymentSnapshotClass`, `MLModelGroupSnapshotClass`, `TagSnapshotClass`, `GlossaryTermSnapshotClass`, `GlossaryNodeSnapshotClass`, `DataHubPolicySnapshotClass`, `SchemaFieldSnapshotClass`, `DataHubRetentionSnapshotClass`.
- `MetadataWorkUnit(mce=...)`, `MetadataWorkUnit.from_metadata(mce)` and `auto_workunit` with an MCE: use `MetadataChangeProposalWrapper(...).as_workunit()`. `MetadataWorkUnit.decompose_mce_into_mcps` goes with MCE work units and does not warn on its own. A custom transformer that builds MCEs: output MCPs.
- `datahub.emitter.mce_builder`: `make_lineage_mce` (use an MCP with `UpstreamLineageClass`); `can_add_aspect_to_snapshot`, `can_add_aspect`, `assert_can_add_aspect` (use `mcp_builder.entity_supports_aspect(entity_type, aspect_type)`, which takes an entity type and returns a bool); `get_aspect_if_available`, `remove_aspect_if_available`, `get_or_add_aspect`, `set_aspect` (read or emit the aspect as an MCP).
- `DataFlow.generate_mce`: use `DataFlow.generate_mcp`, which also emits the status aspect and, when set, the platform-instance aspect, and uses the flow's `name` (falling back to `id`) as its display name.
- Passing an MCE to `DataHubGraph.emit_all`, `SynchronizedFileEmitter.emit`, `DataHubLiteLocal.write`, a built-in transformer's `transform()`, `MetadataWorkUnit.generate_workunit_id`, or directly to the `write_record_async` of the `datahub-rest`, `datahub-kafka`, `datahub-pg-queue`, `datahub-lite` and `file` sinks (and `DatahubRestSink.emit_async`): pass MCPs. These do not warn on their own; the MCE already warned where it was built or read. Passing MCEs to `write_metadata_file` warns.
- `read_metadata_file` and `GenericFileSource.iterate_generic_file` on a file that contains MCEs: rewrite the file as MCPs, for example by running it through the `file` source into the `file` sink. `GenericFileSource.iterate_mce_file`: use `read_metadata_file(pathlib.Path(path))`, or `iterate_generic_file`, which takes a `FileInfo` from `get_filenames()` and yields `(index, record)` pairs.
- `LegacyMCETransformer`: use `SingleAspectTransformer` or `MultipleAspectTransformer`. `AutoHelperTransformer`: use the helper in the source's `get_workunit_processors`. `SqlWorkUnit`: use `MetadataWorkUnit`.
- The recipe key `source.extractor_config.unpack_mces_into_mcps`: it still splits MCE work units from custom sources into MCPs, and warns when set to `true`; switch the source to MCPs, then remove the key. The `datahub check metadata-file --unpack-mces` flag has no effect; remove it.
- `datahub.testing.mce_helpers`: passing MCEs to `check_goldens_stream`; `assert_mce_entity_urn` (use `assert_mcp_entity_urn`); `assert_entity_mce_aspect` (use `assert_entity_mcp_aspect`, which takes a field-matcher dict and an aspect name instead of an aspect object and type); MCE records in the file read by `get_entity_urns`, `assert_for_each_entity`, `assert_entity_urn_like` and `assert_entity_urn_not_like` (use a file of MCPs; these stop counting MCE records); and the constants `MCEConstants` and `IGNORE_PATH_TIMESTAMPS` (no replacement; these two do not warn).
- pgQueue: the `"mce"` payload kind (warns when a route with that kind is polled, and when set in `PgQueueConsumerConfig.payload_kind_by_route_key`) and `poll_mce_messages` (use the `"mcp"` payload kind and `poll_mcp_messages`).
- When MCE support is removed, these type hints narrow to MCPs only, without a warning beforehand: the `Emitter` protocol's `emit`, `MetadataWorkUnit.metadata`, `DataHubLiteLocal.write`, the return type of `read_metadata_file`, `transform_urns`/`lowercase_dataset_urns`, `CompositeEmitter.emit`, `datahub.cli.cli_utils.ensure_has_system_metadata`, and the pgQueue `PayloadRouteKind`. The constants `DEFAULT_MCE_KAFKA_TOPIC` and `MCE_KEY` in `datahub.emitter.kafka_emitter` are removed (no replacement; they do not warn).

### Env OAuth applies to clients with an explicit GMS host ([#18547](https://github.com/datahub-project/datahub/pull/18547))

**(Python SDK / OAuth)** A client built with an explicit GMS host and no token now uses `DATAHUB_AUTH_TYPE` env OAuth when its server matches `DATAHUB_GMS_URL` (or `DATAHUB_GMS_HOST`/`DATAHUB_GMS_PORT`/`DATAHUB_GMS_PROTOCOL`). This covers the Airflow REST hook and lineage listener, the Great Expectations and Prefect plugins, and `DataHubGraph(DatahubClientConfig(server=..., token=None))`. It is the same origin rule as for the `DATAHUB_SYSTEM_CLIENT_ID` / `DATAHUB_SYSTEM_CLIENT_SECRET` credentials.

- **Before:** these clients sent the system client credentials when set, and otherwise connected without credentials.
- **Both set:** when `DATAHUB_AUTH_TYPE` and the system client credentials are both set, env OAuth wins and the system credentials are not sent, as for clients configured entirely from env. Such a client acts as the OAuth principal instead of the system client.
- **No match:** for a server that does not match, or when none of these variables is set, the client still connects without OAuth and logs a warning.
- **Malformed config:** a malformed or unrecognised `DATAHUB_AUTH_TYPE` now raises `ConfigurationError` when such a client is created for the matching server, instead of being ignored.
- **Circuit breakers:** `datahub.api.graphql.BaseApi` already used env OAuth, for any server. It now goes through the same check, so a circuit breaker whose server does not match loses env OAuth. It also no longer logs the credential source it resolved.

**Action:** none if `DATAHUB_AUTH_TYPE` is unset. If it is set, set `DATAHUB_GMS_URL` to the server these clients (including circuit breakers) use, check that the variables `DATAHUB_AUTH_TYPE` requires are present, and unset it for processes that should not authenticate with OAuth.

### dbt: `node_name_pattern` also filters metrics and exposures ([#22220](https://github.com/datahub-project/datahub/pull/22220))

**Before:** `node_name_pattern` did not apply to dbt metrics or exposures, so they were ingested
whatever the pattern said.

**Now:** metrics and exposures are filtered by their dbt unique id, such as
`metric.my_project.revenue` or `exposure.my_project.my_dashboard`, like every other dbt node. A
pattern that allows only some node types now leaves out the metrics and exposures it does not
allow: `allow: ["model\\..*"]` now leaves out exposures, and
`allow: ["model\\..*", "semantic_model\\..*"]` also leaves out metrics. With stateful ingestion's
stale metadata removal on, the metrics and exposures an earlier run ingested are then
soft-deleted. Filtering a node still never removes what depends on it: a metric built on a
filtered semantic model is kept, with its lineage to that semantic model. The one exception, as
before, is that no metric is ingested when every semantic model is filtered, since metrics belong
to the project's semantic model.

**Action:** to keep ingesting metrics and exposures with such a pattern, add them to `allow`, for
example `metric\\..*` and `exposure\\..*`.

### Request-per-minute limits hold with parallel requests ([#22163](https://github.com/datahub-project/datahub/pull/22163))

**Affected config:** Mode recipes with `max_threads` above 1, Vertex AI recipes with `rate_limit: true`, and Slack recipes.

**Before:** parallel Mode and Vertex AI requests could go over the per-minute limit, and Slack's public channel listing got at most half of `api_requests_per_min`.

**Now:** parallel Mode and Vertex AI runs stay within the per-minute limit you set (`api_options.requests_per_minute` for Mode, `requests_per_min` for Vertex AI) and may take longer. Slack's public channel listing gets the full `api_requests_per_min`.

**Action:** none.

### Quickstart: no-version quickstart now runs v1.10.0 images on master compose with OpenSearch 3

**Affected:** `datahub docker quickstart` with no `--version`, because the CLI reads the quickstart version mapping from `master`.

**Before:** it used the v1.9.0 compose and images, which run OpenSearch 2.19.3 on the `osdata` volume (as noted in the v1.10.0 `#21030` entry below).

**Now:** it uses the master compose with the v1.10.0 images, superseding the v1.10.0 `#21030` default. That compose runs OpenSearch 3.7 on the `os3data` volume. The CLI keeps an existing install whose data is on the `osdata` volume (quickstart v1.5.0 to v1.9.0) on OpenSearch 2.x, so its search data stays readable. A new install starts on OpenSearch 3.x.

**Action:** upgrade the `datahub` CLI before you run quickstart. CLI versions without this change read the same mapping but do not keep OpenSearch 2.x installs, so an existing `osdata` install started with them starts with an empty search index. To stay on OpenSearch 2.x on purpose, set `DATAHUB_SEARCH_TAG=2.19.3`, `DATAHUB_SEARCH_VOLUME=osdata` and `ELASTICSEARCH_INDEX_DOC_IDS_SCHEMA_FIELD_HASH_ID_ENABLED=false` every time you run quickstart; see [Quickstart](../quickstart.md). To move to OpenSearch 3.x, back up, run `datahub docker nuke`, start quickstart, and restore.

### Vertex AI: `rate_limit` paces every request ([#22173](https://github.com/datahub-project/datahub/pull/22173))

**Affected config:** Vertex AI recipes with `rate_limit: true`.

**Before:** `requests_per_min` paced list pages and some reads. Pipeline run details, experiment run details, some model reads and retry attempts were sent without waiting.

**Now:** with `rate_limit` on, every request to Vertex AI, each retry included, counts against one `requests_per_min` budget for the whole run. A project with a long pipeline history takes longer: at the default of 600, every 600 pipeline runs add at least a minute. Some repeated reads are gone, so other parts are faster.

When a request hits the Vertex AI quota (a 429 error), it waits one minute and is tried once more, with `rate_limit` on or off. That wait happens at most once per kind of call, project and region in a run. If the same kind of call hits the quota again later in the run, in the same project and region, it is not retried. It is handled like any temporary error: what it reads keeps its previous version, and the report lists that read under `lost_reads`. The report lists the waits in `quota_retry_waits`.

When a request meets a server error, a timeout, a dropped connection or a failed token refresh, it is tried again, list requests included. New tries start within two minutes of the first one, and that time includes any wait for a `requests_per_min` slot, so a try that starts near the end can still wait for a slot and then run for up to 60 seconds. A quota wait starts a new two minutes. Each attempt waits at most 60 seconds for a reply. The report shows the largest counts of these retries in `temporary_error_retries`.

**Action:** none. If ingestion now runs past a scheduler timeout, raise the timeout.

### Vertex AI: model, model group and training data links are only added ([#22195](https://github.com/datahub-project/datahub/pull/22195))

**Affected config:** Vertex AI recipes with `include_models: true` (the default).

**Before:** each run replaced the `trainingJobs` and `downstreamJobs` of a model and a model group, and the datasets of a model's training data, with the links it found in that run. A lineage-only update could write a bare model or model group that the run had not written.

**Now:** the run reads the links DataHub stores and only adds to them, so a link to a job or dataset that was removed in Vertex AI stays, as does a link the connector no longer produces. One exception is a pipeline task run in `downstreamJobs`: a stored one is dropped when the run writes or updates that model or model group. The other is that a version's pipeline source run is replaced as described in "Vertex AI pipeline task runs link to the model versions they make and use". A lineage-only update is written only over what DataHub already stores for it: the properties of a model or model group, or a model's training data. When that is not stored, the update is not written, and the report counts it in `lineage_only_writes_skipped`. A model version or model group that a training job read in the same run outputs is not soft-deleted by stale-entity removal, even when the run writes nothing for it: one the recipe excludes, or one another recipe ingests. As before, a model that only a pipeline task or an experiment uses is soft-deleted when the run does not write it, and so is a model deleted in Vertex AI. One case is new: when a temporary error keeps a run from reading a training job in full, the model version and model group that the job names are kept, even if they were deleted in Vertex AI, because a run must not soft-delete what it could not read. Before, they were soft-deleted. The next run that reads that job in full soft-deletes them. A model that DataHub does not store, such as one `model_name_pattern` denied before it was ever ingested, gets no lineage-only update, so its training job's output can point at a model that is not in DataHub. If DataHub refuses the read (401, 403 or 404), a listed project fails the run with "DataHub could not be read"; a 404 can also mean that the server address does not point at DataHub GMS. The Vertex AI source page says how every other failure to read DataHub is handled. With no DataHub connection, each model and model group the run writes carries only its own links, which replace the stored ones, and no lineage-only update is written. A warning says so, except for sinks that do not write to DataHub (`file`, `console`, `blackhole` and `datahub-lite`), which get an info; loading the output of a `file` or `console` sink into DataHub later replaces the stored links.

**Action:** none for most users. The token that the recipe uses for DataHub (`datahub_api`, or the `datahub-rest` sink) needs read access to DataHub. A recipe with a `datahub-kafka` sink needs `rest_fallback` or `datahub_api` so the stored links can be read.

### dbt sources are named by their `identifier` ([#19522](https://github.com/datahub-project/datahub/pull/19522))

- **(Ingestion / dbt)** A dbt **source** whose physical table name differs from its logical name (its `identifier` is set to something other than the source `name`) is now modeled on the target platform using that `identifier`, so its warehouse dataset URN — and therefore its lineage and warehouse siblings — points at the real table. Previously the connector ignored a source's `identifier` unless the deprecated `use_identifiers` flag was enabled, building the URN from the logical `name` instead. Models, seeds, and snapshots are unchanged (their physical name comes from `alias`, which was already resolved). **Action:** none for the common case where `identifier` matches `name`. If you ingest renamed sources, their source datasets will be re-created under the corrected `identifier`-based URN on the next run and the old logical-name URN will be soft-deleted by stateful ingestion — a one-time migration; update any hardcoded references to those source URNs. The `identifier` is used as written, so a source declared with an upper-case `identifier` now shows that case as its dataset name, and in its URNs when `convert_urns_to_lowercase` is `false`.

### Python SDK emitters reject unreadable entity URNs ([#19374](https://github.com/datahub-project/datahub/pull/19374))

- **(Python SDK / Ingestion)** The REST and Kafka emitters now reject an `entityUrn` that `Urn.from_string` cannot parse, raising `InvalidUrnError` before the write is sent. Previously such a URN was accepted by GMS — which only rejects reserved characters inside URN components when `STRICT_URN_VALIDATION_ENABLED` is enabled, and that defaults to false — then persisted, after which every typed-URN read of that entity failed forever with nothing surfaced at write time. The guard parses with `Urn.from_string`, so it accepts exactly what a reader accepts and can only reject URNs that were already unreadable. Two shapes are affected in practice: reserved characters (`(`, `)`, `,`, `␟`) left unencoded inside an id, and structurally malformed URNs such as a dataset URN whose platform component is not a `dataPlatform` URN. Reading an already-persisted bad URN, constructing a `MetadataChangeProposalWrapper` from it, and soft-deleting it (a `Status(removed=True)` write) are deliberately unaffected, so migration tooling, `datahub delete` and stateful ingestion's stale-entity removal can still handle existing entities. The pgQueue emitter applies the same check. **Action:** build URNs with the typed classes (`DatasetUrn(...)`, `DashboardUrn(...)`) or the `make_*_urn` builders, which URL-encode reserved characters for you, rather than assembling URN strings by hand.

### SDK: structured property patches replace the property's existing value ([#20253](https://github.com/datahub-project/datahub/pull/20253))

**Affected code:** Python `set_structured_property`, `add_structured_property`, `set_structured_property_manual` and `add_structured_property_manual` on patch builders, the Java `StructuredPropertiesPatchBuilder` setters, and form answers in the UI, which GMS writes with the Java builder.

**Before:** SDKs from v1.6.0 up to this release key these writes on the property urn plus the attribution source. If the property already has a value from a different source, including one set in the UI or by an action, the write adds a second value assignment and GMS rejects the whole patch, so the other properties in it are not written either. Sent asynchronously, the failure appears only in the GMS or MCE consumer logs, not to the caller. SDKs older than v1.6.0 key these writes on the property urn alone and are not affected.

**Now:** these writes are keyed on the property urn alone, so a write replaces the existing value, regardless of which source wrote it. If an aspect still holds two values for one property, written before GMS rejected that, any structured property patch to it now merges them into one entry instead of being rejected; the merged entry can take its values from one and its attribution or creation stamp from the other. Removes behave as before: `remove_structured_property(key)` deletes the value, and `remove_structured_property(key, attribution_source=...)` deletes it only if that source wrote it. The source-scoped remove keeps the source in its key, so a builder given it along with writes sends them in separate requests: two, or more if the same property alternates between them. See the next entry for how a builder orders requests. The Java `setStringProperty(urn, value, attributionSource)` overload is deprecated; the source was never stored.

**Action:** if you use an SDK from v1.6.0 up to this release, upgrade it; SDK writes need no server change. If you use forms, upgrade GMS. In Java, a builder given a source-scoped `removeProperty` along with other operations needs `buildAll()` instead of `build()`: `build()` on such a builder now throws `IllegalStateException` at run time, which the compiler does not catch. Don't send `If-Version-Match` on each request from such a builder: the first request changes the aspect version and the rest are rejected.

### SDK: patch builders send requests in call order ([#20253](https://github.com/datahub-project/datahub/pull/20253))

**Affected code:** Python patch builders (`DatasetPatchBuilder` and the other entity builders) that, in one builder, mix operations on one aspect that use different array keys:

- tags: `add_tag` with a `remove_tag` that has no `attribution_source`, which removes the tag from every source;
- terms: `add_term` with `set_terms_for_source`;
- structured properties: writes with a source-scoped `remove_structured_property`.

Links are affected the same way, without attribution: `add_institutional_memory` with the `_by_url_and_label` methods.

**Before:** a builder sent one request per aspect unless its operations on that aspect used more than one set of array keys. In that case `build()` sent one request per set, in the order each set first appeared, so an operation could reach GMS before an earlier one on the same entry. For example, `add_tag(t)`, `remove_tag(t)`, `add_tag(t)` sent two requests, both adds and then the remove, and the tag ended up removed.

**Now:** builders that use one set of keys still send one request per aspect. A builder that mixes keys starts another request only when an operation would otherwise be sent before an earlier operation on the same entry, so the result matches call order. Such a builder can send more requests than before: the example above sends three, and the tag is kept.

**Action:** none, unless code relied on the old order or on the number of requests `build()` returns.

### Power BI: opt-in OneLake lineage for Fabric Lakehouse and Warehouse SQL endpoints ([#20884](https://github.com/datahub-project/datahub/pull/20884))

**Before:** a semantic-model table (or Dataflow Gen2 entity) that reads a Microsoft Fabric
Lakehouse or Warehouse through its SQL analytics endpoint (an M query calling
`Sql.Database("<endpoint>.datawarehouse.fabric.microsoft.com", ...)`) got its upstream lineage edge
on a generic SQL Server (`mssql`) dataset.

**Now:** nothing changes by default. With the new `extract_fabric_endpoint_lineage: true`, the edge
lands on the OneLake table (`fabric-onelake` platform, the URN the OneLake connector emits). The
flag works in both `metadata_api_mode` settings, because the admin scan also lists the workspace's
Lakehouses and Warehouses. When you turn it on, with the default `incremental_lineage: false`, the
edge is rewritten in place on the next run; no entity is deleted, but the old `mssql` dataset the
edge pointed at no longer receives lineage from Power BI. With `incremental_lineage: true`, the new
OneLake upstream is added while the old `mssql` upstream stays, so run once with
`incremental_lineage: false` or remove the old upstream by hand. Endpoints that cannot be matched to
a Lakehouse or Warehouse of the same workspace keep their `mssql` edge and are reported as warnings.
The OneLake edge is kept even if you narrowed `dataset_type_mapping` to leave out SQL Server, the
same as DirectLake lineage, so a table that had no upstream edge under such a mapping now gets one.

**Action:** none unless you turn on `extract_fabric_endpoint_lineage`. If you do, ingest the Fabric
items with the OneLake connector so the new edge lands on an existing dataset, and map the workspace id in `server_to_platform_instance` if that source sets a platform
instance. By default Power BI lowercases lineage URNs while the OneLake connector keeps schema,
table and column casing, so if those names use mixed case, add the pipeline-level
`flags.auto_resolve_lineage_urns` with `platform: fabric-onelake` to the Power BI ingestion recipe
(see [Lineage URN casing](../../metadata-ingestion/docs/dev_guides/lineage_urn_casing.md)). It reconciles both table and column
references with the OneLake datasets already in DataHub. Setting `convert_urns_to_lowercase: true`
in the OneLake ingestion recipe aligns the table-level edges, but it also lowercases that connector's
column names (column-level edges from Power BI keep the source's column casing) and re-keys datasets
it already ingested. Setting `convert_lineage_urns_to_lowercase: false` in the Power BI recipe only
covers table navigations and DirectLake, not SQL queries.

### Power BI: page and tile charts list only the tables they read ([#20885](https://github.com/datahub-project/datahub/pull/20885))

**Before:** with `extract_report_field_usage` enabled, a report page chart and a tile pinned from a
report listed every table of the semantic model as an input.

**Now:** with `extract_report_field_usage` enabled, a page chart and a tile pinned from a report list
as inputs only the model tables their fields read, so chart-to-table lineage edges to tables those
charts do not read are removed on the next run. Only tables emitted in the same run count, so a
model left out by `filter_dataset_endorsements` gives its charts no table inputs. Two new flags,
both off by default and usable in either `metadata_api_mode`, add more: `name_untitled_tiles` names
an untitled tile `Tile <n>` after its 1-based position in the dashboard's tile list, and
`extract_report_page_urls` links each report page chart to the page in the Power BI service.

**Action:** none if you do not use `extract_report_field_usage`. If you turn on
`name_untitled_tiles`, note that reordering a dashboard's tiles can rename its untitled tiles; the
chart URNs do not change.

### Qlik Sense on-prem: QVD paths with reload variables or wildcards become pattern datasets ([#22160](https://github.com/datahub-project/datahub/pull/22160))

**Before:** a QVD path whose folders or file name hold variables set at reload, such as
`ItemsAggr_$(vYearMonth).qvd`, or a `LOAD` wildcard got no lineage and was listed in
`unresolved_qvd_paths`.

**Now:** such a path is linked as one QVD dataset named by the path with a `*` for each such part,
such as `.../dw/*/itemsaggr_*.qvd`, so the app that stores it and the apps that load it are linked
through it. On the first on-prem run after upgrading, these datasets appear in the catalog.

**Action:** nothing, to get the new lineage. To keep the old behavior and create no datasets with
`*` in their names, set `on_prem.link_qvd_path_patterns: false` in your Qlik Sense ingestion recipe.
Pattern datasets an earlier run created are then soft-deleted only with stateful ingestion's stale
metadata removal on; otherwise delete them yourself. Their lineage is not removed, as an
unresolved `STORE` path leaves the QVDs the app writes unknown.

### AWS Glue: dropped Iceberg columns are excluded from the schema ([#22152](https://github.com/datahub-project/datahub/pull/22152))

AWS Glue ingestion now omits columns marked as non-current by Iceberg. On the first run
after upgrading, previously ingested dropped columns appear as removals in the dataset's
schema history.

**Action:** No change is needed to ingest the current schema. To keep the old behavior, set
`include_non_current_iceberg_columns: true` in your Glue ingestion recipe.

### Kafka: JSON Schema and Protobuf topics now carry their schema's annotations ([#21814](https://github.com/datahub-project/datahub/pull/21814))

**Affected config:** Kafka recipes that ingest topics whose value schema in the schema registry is JSON Schema or
Protobuf.

**Now:** those topics are read the way Avro topics already were.

- The schema's description (JSON Schema `description`, Protobuf comments) becomes the topic and field descriptions.
- Keywords outside the JSON Schema vocabulary (for example `x-owner` or `tags`), and Protobuf custom options, are kept
  in each field's JSON properties. A `tags` keyword now adds tags with no recipe change, since `schema_tags_field`
  defaults to `tags`. With `meta_mapping` or `field_meta_mapping` set, they also add owners, tags, glossary terms and
  structured properties, as they do for Avro.
- Keywords written next to a JSON Schema `$ref` are kept, so a `description` beside a `$ref` now replaces the
  referenced schema's.
- Non-Avro topics get a `Schema Record Name` custom property naming the value message or title.

**Action:** none for most recipes. Expect new descriptions and, where your mappings match these annotations, new
owners, tags, terms and structured properties on JSON Schema and Protobuf topics. The new `write_semantics: PATCH`
option merges them with values already in DataHub instead of replacing them; it needs a DataHub connection (the
`datahub-rest` sink or `datahub_api`).

### Remote executor on/off settings read `true`/`1` and `false`/`0` ([#21662](https://github.com/datahub-project/datahub/pull/21662))

The remote executor's on/off settings `INGESTION_DEPENDENCY_RESOLUTION_ENABLED`, `DATAHUB_EXECUTOR_PRINT_SUBPROCESS_LOGS` and `INGESTION_EXTRA_PIP_REQUIREMENTS_ENABLED` (all on by default) now read `true` or `1` as on and `false` or `0` as off, ignoring case and surrounding spaces. An empty value counts as not set and leaves the setting on. Any other value, such as `no` or `off`, logs a warning and leaves the setting on. Before, only a case-insensitive exact `true` turned the setting on; other values, including an empty value and values with surrounding spaces, turned it off.

**Action:** if you turn one of these settings off with a value other than `false` or `0`, including an empty value, change it to `false`.

### SQL Server: each SQL Agent job step gets its own dataJob ([#22097](https://github.com/datahub-project/datahub/pull/22097))

**Affected:** `mssql` and `mssql-odbc` ingestion with `include_jobs` on (the default) in instances
that have SQL Server Agent jobs.

**Before:** every step of a job was emitted under one dataJob named after the job, for example
`urn:li:dataJob:(urn:li:dataFlow:(mssql,Nightly Load,PROD),Nightly Load)`. Each step overwrote the
one before it, so only the last step's command and properties were kept. With
`incremental_lineage: false` (the default), every run also sent an empty `dataJobInputOutput` for that
dataJob, which erased lineage added to it by hand. With `incremental_lineage: true` the empty aspect
was already dropped.

**Now:** each step is its own dataJob, keyed and named by its step name, for example
`urn:li:dataJob:(urn:li:dataFlow:(mssql,Nightly Load,PROD),Step One)`. Job steps no longer emit
`dataJobInputOutput`. The dataFlow URN for the job is unchanged. Renaming a step in SQL Server now
changes its URN.

**What to do:** check for leftover job-named dataJobs after the first run. The old dataJobs are
soft-deleted only when stateful ingestion with stale-metadata removal is on, and only if the run's
change in entities stays under `stateful_ingestion.fail_safe_threshold` (default 75%). A run where
job steps make up most of the entities can exceed it; stale-entity removal is then skipped and
reported in the run report, and the old dataJobs stay next to the new ones. In that case raise the
threshold for one run, or delete the old dataJobs yourself. Without stateful ingestion, delete them
yourself.
Anything added by hand to the old dataJobs (docs, owners, tags, lineage) has to be added again to the
step dataJobs.

### SQLMesh: external models with variables in their names get new URNs ([#22049](https://github.com/datahub-project/datahub/pull/22049))

**Affected:** SQLMesh ingestion of external models whose names use SQLMesh variables, such as
`my_db.@{src_schema}.@{src_table}`.

**Before:** the dataset was named with the variables as written (e.g. `my_db.@{src_schema}.@{src_table}`),
together with a warehouse sibling that no warehouse connector emits, and models that read the table
didn't link to it.

**Now:** the name is rendered with the variables of the model's gateway and repo (e.g.
`my_db.my_schema.events`), so the
external model is the table it stands for and its dependents' lineage reaches it. `model_name_pattern`
matches this rendered name too, so allow or deny patterns written against `@{...}` names must be
updated to the rendered names.

**What to do:** nothing for new runs. With stateful ingestion's stale-metadata removal on, the next run
soft-deletes the old `@{...}` SQLMesh datasets. The warehouse-platform entries created next to them may
stay; delete them if you want them gone. Anything added by hand to the old datasets (docs, owners, tags)
has to be added to the new ones.

### PATCH on aspects without a patch template ([#21463](https://github.com/datahub-project/datahub/pull/21463))

Aspects without a built-in patch template now accept JSON Patch (RFC 6902) operations, where a
PATCH used to fail with a server error. This covers aspects defined in model plugins and stock
aspects such as `subTypes`, `container` and `schemaMetadata`. A patch to a path that the aspect
does not have is rejected (HTTP 400, or 422 on Rest.li), so a change is never dropped silently. For
example, `for_field(..., editable=False).add_tag(...)` in the Python SDK targets a path that
`schemaMetadata` does not have, and it still fails: use the default `editable=True`. A patch on
these aspects that fails validation or cannot be applied returns a client error (4xx) instead of
a server error.

### GraphQL: create and update mutations report a saved change whose state cannot be read ([#21988](https://github.com/datahub-project/datahub/pull/21988))

**Affected:** API clients that call these GraphQL mutations and handle their errors: `createApplication`,
`createBusinessAttribute`, `updateBusinessAttribute`, `upsertDataContract`, `createDataProduct`,
`updateDataProduct`, `createDataHubFile`, `createForm`, `updateForm`, `upsertPageModule`,
`upsertPageTemplate`, `updateOwnershipType`, `createQuery`, `updateQuery`, `createStructuredProperty`,
`updateStructuredProperty`, `removeStructuredProperties` and `updateView`.

**Before:** if the change was saved but the response could not be built from what was stored, the
mutation returned `null` or failed with a generic error.

**Now:** the mutation fails with a `SERVER_ERROR` that says the change was saved but its current state
could not be read. The response is built from what the write returned, and read from the primary
store only for what the write did not return, so this is rare.

**What to do:** treat this error as "saved", not "failed". Check the entity before you submit the
change again, because repeating a create can make a duplicate.

### Data contracts: lifecycle stages, and ODCS contract status maps to them ([#21925](https://github.com/datahub-project/datahub/pull/21925))

**Affected:** instances with data contracts, and ODCS ingestion with a DataHub connection.

**Now:**

- The built-in Draft, In Review, Deprecated and Archived lifecycle stages apply to data contracts. New instances get this from the default stages. On existing instances a one-time, non-blocking system update adds `dataContract` to those four stages and records what it did per stage. A stage set to apply to every entity type or to none, or deleted, is left as it is.
- A dataset's contract is the most current one: an active contract over a deprecated one, and either over a draft or one in review. An archived or soft-deleted contract is never picked. The `upsertDataContract` mutation edits that same contract; before, it edited whichever of the dataset's contracts came back first, even a soft-deleted one.
- ODCS sets the stage from the contract's `status`: `proposed` → In Review, `draft` → Draft, `deprecated` → Deprecated, `retired` → Archived, and `active` clears it. The file decides, so a stage set in DataHub on an ODCS contract lasts until the next run, unless a transition policy an admin added to the stage refuses the move.
- With `emit_data_contract` on (the default), a `retired` ODCS contract's data contract is archived instead of soft-deleted: hidden from default search, browse and its dataset, but kept. Clearing the stage in DataHub restores it until the next run; setting the contract's status back to `active` restores it for good. Stale removal soft-deletes it once its file is gone. Where the server doesn't accept a stage on data contracts, ODCS writes the contract without it and soft-deletes a retired one as before, with an info in the run report.

**Action:** none. To skip the system update, set `SYSTEM_UPDATE_LIFECYCLE_STAGES_DATA_CONTRACTS_ENABLED=false`; ODCS then uses only stages that already apply to data contracts, so on an existing instance it writes contracts without a stage until you add `dataContract` to the stages yourself.

### ODCS: deprecated and retired contracts ([#21893](https://github.com/datahub-project/datahub/pull/21893))

**Affected:** ODCS ingestion of contracts whose `status` is `deprecated` or `retired`, and of `active` contracts whose schema entry no longer sets `deprecated`. Contracts that are `draft` or `proposed` are unchanged.

**Now:**

- A `deprecated` contract shows as active, because it stays in force until it is retired.
- A `retired` contract no longer gets a data contract or assertions, and doesn't add its table to its data product. With `emit_data_contract` on (the default) and a DataHub connection, the data contract an earlier run created is archived (see [#21925](https://github.com/datahub-project/datahub/pull/21925)), or removed where the server doesn't accept that, at the end of the run, unless another contract in the same run emits that data contract urn or part of the run couldn't be read; stale removal cleans up its assertions. Restoring it in DataHub lasts until the next run. A contract on a physical table that may be hand-written is reported instead of removed.
- Both mark the contract's logical `odcs` dataset deprecated, when it has one. A one-server contract bound to its physical table has none, so its status is only reported.
- Deleting `deprecated` from an `active` contract's schema entry now clears the deprecation an earlier run set on its logical dataset, with a DataHub connection. Before, the dataset stayed deprecated until the entry said `deprecated: false`.

**Action:** none. When a contract is `active` again, ODCS clears the deprecation an earlier run set, with a DataHub connection; an active contract sharing the dataset with a deprecated or retired one in the same run wins without one. A deprecation set by hand in DataHub is left alone. To keep a logical dataset deprecated, keep `deprecated: true` on its schema entry.

### ODCS: latency SLAs, support links, business names and field glossary terms ([#21681](https://github.com/datahub-project/datahub/pull/21681))

**Affected:** ODCS ingestion of contracts with `latency` SLAs, `support` channels, or properties with a `classification`, a business definition or a `businessName`.

**Now:** re-ingesting a contract adds:

- a freshness assertion per `latency` SLA (with `emit_assertions`, the default), referenced from the data contract when one is written;
- each `support` channel's URL as a link on the logical dataset, for entries that have one;
- glossary terms on fields, from `classification` and property business definitions;
- a `**Business name:**` line in the logical dataset's field descriptions.

Property business definitions such as `term:order_line` are no longer reported as skipped links. Latency SLAs that can't be placed or converted (with `emit_assertions` on), and support channels without a URL DataHub can store, are now reported.

**Action:** none.

### ODCS: globs no longer read through symlinked directories by default ([#21897](https://github.com/datahub-project/datahub/pull/21897))

**Affected:** ODCS recipes whose `path` glob reaches contract files through a symlinked directory, or starts at one.

**Before:** only a symlinked file was checked. With `follow_symlinks: false`, the default, a glob still read files under a symlinked directory. With `follow_symlinks: true`, a directory link pointing outside the glob root was followed.

**Now:** those files are skipped with a warning, like a symlinked file. While one is skipped, stale removal removes nothing, so what an earlier run wrote from it stays.

**Action:** to keep reading them, set `follow_symlinks: true`, or point `path` at the real directory. With it on, a link inside the glob must point inside the glob's root; a glob that starts at a link is read wherever the link points.

### Trace API answers for trace IDs that DataHub did not issue ([#21995](https://github.com/datahub-project/datahub/pull/21995))

**Affected:** clients that trace writes made under a trace ID from outside DataHub, such as a `traceparent`
header added by a service mesh, including `ASYNC_WAIT` / `wait_for_completion` writes.

**Before:** since v1.5.0 ([#16577](https://github.com/datahub-project/datahub/pull/16577)),
`/openapi/v1/trace/write/{traceId}` returned HTTP 500 for these trace IDs, because they carry no DataHub timestamp.

**Now:** these trace IDs get results from trace-ID matching only: for aspects that aren't timeseries,
`ACTIVE_STATE` or `NO_OP` when a write stored with the trace ID is found, otherwise `UNKNOWN`. Timeseries aspects
are reported as before (`NO_OP` in primary storage, `TRACE_NOT_IMPLEMENTED` in search). See
[Trace IDs from outside DataHub](../advanced/api-tracing.md#trace-ids-from-outside-datahub) for what isn't
detected. For Java code: `TraceIdGenerator.getTimestampMillis` has returned a nullable `Long` since v1.5.0
([#16577](https://github.com/datahub-project/datahub/pull/16577)); this release doesn't change it.

### API tracing: a trace ID from outside DataHub no longer becomes the trace ID of the request ([#22001](https://github.com/datahub-project/datahub/pull/22001))

**Affected:** callers that send a W3C `traceparent` header to DataHub APIs and expect the trace ID back, for
example a service mesh or an OpenTelemetry-instrumented client, and tooling that then looks up the write by that ID.

**Before:** DataHub continued the caller's trace and returned the caller's trace ID in the `traceparent` response
header and in `telemetryTraceId`. The Trace API could not locate such writes by time, so failed writes stayed
`UNKNOWN` and `ASYNC_WAIT` could wait up to its `wait_timeout`.

**Now:** by default DataHub starts a new trace with a DataHub-issued trace ID and links it to the caller's span.
Read the trace ID from the `traceparent` response header or `telemetryTraceId` instead of reusing your own. Trace
IDs that DataHub issued with a timestamp within ±1 hour of server time, such as those the web UI sends, still
continue; older or more skewed IDs are linked onto a new trace instead.

**To keep the old behavior:** set `TRACE_INGRESS_PARENT_MODE=honor`. The Trace API limits for those IDs are
described in [API Tracing](../advanced/api-tracing.md#trace-ids-from-outside-datahub).

### Dremio: glossary terms from Dremio tags no longer replace other terms on a dataset ([#21760](https://github.com/datahub-project/datahub/pull/21760))

**Affected:** Dremio recipes where datasets have tags in Dremio. Each tag becomes a glossary term on the
dataset.

**Before:** each run wrote the dataset's full list of glossary terms. Terms that a user added in the
UI, or that another source wrote, were removed on the next Dremio run.

**Now:** Dremio adds and removes only its own terms, and each one is marked as coming from Dremio.
When a tag is removed in Dremio, its term is removed on the next run. Other terms on the dataset are
kept. Two exceptions:

- A term added in the UI that matches a tag in Dremio becomes Dremio's, so it is removed when the tag
  is removed.
- When a dataset's last tag is removed in Dremio, its term stays in DataHub, as before; remove it in
  the UI.

**After upgrading:**

- Terms that Dremio wrote before this release are not marked as coming from Dremio. On the first run,
  those that still match a tag in Dremio are marked as coming from Dremio. A term whose tag was
  removed in Dremio before you upgraded stays on the dataset; remove it in the UI.
- If your Dremio recipe uses the `set_attribution` transformer, Dremio's terms are now marked as
  coming from Dremio instead of from the source you configured. The terms written under your
  configured source before the upgrade stay, so each term shows twice. Remove the old ones in the UI.

### Term transformers no longer replace terms that a source adds by patch ([#21759](https://github.com/datahub-project/datahub/pull/21759))

**Affected:** recipes that use `simple_add_dataset_terms`, `pattern_add_dataset_terms` or `tags_to_term`
with a source that adds glossary terms by patch, such as BigID. This covers datasets, and containers for
`tags_to_term`.

**Before:** with the default `semantics: OVERWRITE`, the transformer wrote the full list of glossary
terms for such a dataset or container at the end of the run, holding only its own terms. That removed
the terms the source had just added, and terms added in the UI. With `semantics: PATCH`, it read the
terms on the server and wrote them back with its own. If that read came before the source's patch was
applied, it undid the source's changes from that run.

**Now:** for such a dataset or container, the transformer adds its own terms and keeps all others,
with either `semantics` setting. `replace_existing: true` and `semantics: OVERWRITE` have no effect on them, so the source's terms stay; if your recipe sets either explicitly, the run logs a warning once. Entities whose source writes the full term list are not affected.

### dbt Ingestion column lineage keeps the model's column casing ([#20242](https://github.com/datahub-project/datahub/pull/20242))

**(Ingestion / dbt)** On target platforms with case-insensitive column names (such as BigQuery
or Snowflake), dbt column-level lineage now restores known, unambiguous downstream column names to match the
schema instead of being lowercased. Before, those edges pointed at fields that don't exist in the schema,
so the lineage tab didn't show column edges for them. This only applies when `convert_column_urns_to_lowercase`
is set to `false`.
**Action**: none. The corrected lineage appears on the next ingestion run.

### CLI: `datahub datapack load` and `unload` stop with an error in more cases, and load records need this CLI version ([#21937](https://github.com/datahub-project/datahub/pull/21937))

**Affected:** anyone who loads or unloads data packs with `datahub datapack`, especially from scripts.

**Now:**

- `datahub datapack unload` exits with an error when rolling back a load fails. Before, it could exit as if it had succeeded. The loads it did not roll back stay recorded, so you can run `unload` again to retry.
- An unload without `--hard` keeps the pack's load record. The entities are soft-deleted, and `unload --hard` can still remove them later.
- Load records written by this CLI version cannot be read by older versions. A downgraded CLI cannot unload packs that this version loaded. Running an older CLI's `load` for a pack that this version loaded replaces the load record, so the loads this version recorded can no longer be unloaded.
- `datahub datapack load` checks every record before it writes anything. If a record in the pack's regular files refers to a kind of entity the server does not have, or this CLI cannot read it, the load stops without writing, and `load --dry-run` exits with an error. Before, the load wrote what the server accepted. Records whose entity type or aspect the server does not register are still dropped and counted, not stopped on, and a record this CLI cannot read in a Cloud-only file is sent as written with a warning.

**Action:** make scripts that call `datahub datapack unload` or `datahub datapack load` (with or without `--dry-run`) handle a non-zero exit. Do not mix CLI versions for data packs on one machine. Unload packs before you downgrade the CLI, or upgrade it again to unload them. If a load now stops, fix the records it names, or move records that need DataHub Cloud into the pack's Cloud-only files.

### PATCH writes are checked against `@UrnValidation` ([#21465](https://github.com/datahub-project/datahub/pull/21465))

PATCH writes are now checked against `@UrnValidation` for the URNs they add, as UPSERT writes
already were. For example, a PATCH that adds a platform that does not exist to a structured
property's `allowedPlatforms` is now rejected. URNs the aspect already holds are not checked again,
so a stored reference to a deleted entity does not block unrelated edits. A PATCH sent through the
asynchronous ingestion path that fails this check goes to the failed-MCP topic, like other
pre-commit validation failures, rather than being rejected when it is submitted.

### Docker Compose 2.24 or later for local Docker stacks ([#21821](https://github.com/datahub-project/datahub/pull/21821))

**Affected:** building or running DataHub from a repository checkout with the compose files in `docker/profiles/` (Gradle `quickstart*` tasks, `scripts/dev/datahub-dev.sh`, plain `docker compose`).

**Now:** those compose files use optional `env_file` entries, which need Docker Compose 2.24.0 or later (was 2.20). The Gradle check `:docker:minDockerCompose2.24` fails on older versions. `datahub docker quickstart` is not affected: its compose file has no `env_file` entries.

**Action:** upgrade Docker Compose to 2.24.0 or later if `docker compose version` reports an older version.

### Python SDK: Domain patches need a server from this release ([#17853](https://github.com/datahub-project/datahub/pull/17853))

**Affected:** Python code that writes `DomainPatchBuilder` name, description or parent changes, or calls `Domain.generate_mcp(upsert=True)` without the stored `domainProperties`.

**Now:** the server applies these patches with a new `domainProperties` patch template. Older servers reject them. The `datahub domain` CLI commands and `Domain.emit()` to a `DataHubGraph` write the full aspect instead, so they also work against older servers.

**Action:** none for the CLI. For SDK patches, upgrade the server first.

### Ingestion sources record their run history ([#20668](https://github.com/datahub-project/datahub/pull/20668))

Ingestion sources can now be sorted and filtered by their last run. A new MAE consumer hook
records each run's status changes on the source, and a non-blocking system update fills this in
for existing sources from their latest runs. Nothing needs to change to upgrade.

- To turn the hook off, set `ENABLE_INGESTION_SOURCE_RUN_EVENTS_HOOK=false`. Sources then stop
  updating their last run.
- To skip the system update, set `BOOTSTRAP_SYSTEM_UPDATE_INGESTION_SOURCE_RUN_EVENTS_ENABLED=false`.
  Its page size is `BOOTSTRAP_SYSTEM_UPDATE_INGESTION_SOURCE_RUN_EVENTS_BATCH_SIZE` (default 500).
- To run the system update again for every source, for example after the hook was turned off for a
  while, set `REPROCESS_INGESTION_SOURCE_RUN_EVENTS=true` for one system update.

### Python SDK: stricter lineage inputs on charts, dashboards and datasets, and Metric lineage changes ([PR #21764](https://github.com/datahub-project/datahub/pull/21764))

These changes affect scripts that use the Python SDK (`datahub.sdk`):

- `Chart` input datasets and `Dataset` upstreams now only accept dataset URNs. Passing any
  other URN, such as a metric, raises an error instead of writing an invalid edge. To record
  that a chart, dashboard or dataset reads a metric, use the new `upstream_metrics` argument.
- The `set_*` methods that take a list now replace the existing list instead of adding to it,
  as `Chart.set_input_datasets` already did. This covers `Dashboard.set_input_datasets`,
  `Dashboard.set_charts` and `Dashboard.set_dashboards`. If your script calls one of them more
  than once, or calls it on an entity read from DataHub to add to what is there, it now keeps
  only the last list. To add one item, use `add_input_dataset`, `add_chart` or
  `add_dashboard`, or pass the full list.
- `Metric(derived_from=...)`, `set_derived_from` and `add_derived_from` now only accept
  metric URNs or `Metric` entities, as does the new `remove_derived_from`. Passing any other
  string, such as a dataset URN, raises an error instead of writing an invalid edge. To
  record the datasets a metric reads, use `upstream_datasets`.
- `Metric(...)` no longer clears a metric's lineage when `derived_from` or
  `upstream_datasets` is left out. Before, writing a `Metric` to update only its description
  or owners also removed the metrics it derives from and the datasets it reads. Now a left-out
  argument keeps what DataHub has. If your script relied on the clearing, pass
  `derived_from=[]` or `upstream_datasets=[]`. One exception: passing `upstream_fields`
  without `upstream_datasets` replaces the upstream datasets with the datasets of those
  columns, so pass `upstream_datasets` with the full list when the metric reads others too.
- `Metric.upstream_datasets` now returns `None` when no upstream datasets are set, instead of
  an empty list: on a `Metric` created without `upstream_datasets`, or read from DataHub with
  none stored. If your script loops over it, use `metric.upstream_datasets or []`.

### ClickHouse: column lineage from every materialized view writing to the same table ([#21804](https://github.com/datahub-project/datahub/pull/21804))

**Affected config:** ClickHouse recipes with `include_view_lineage` on (default) that have materialized views with a `TO` table.

**Now:** a table that several materialized views write `TO` gets column lineage from all of them, not only the last one. Each materialized view's query on the table has its own Query entity, so the Query on a `TO` table gets a new URN once, even when only one view writes to it.

**Action:** none required. The Query from earlier runs stays on the table's Queries tab; delete it with `datahub delete --urn "<query urn>"` if you want it gone.

### Databricks Unity Catalog: metric column lineage for metric views ([#21776](https://github.com/datahub-project/datahub/pull/21776))

**Affected config:** Unity Catalog recipes that emit metric views as semantic models (`emit_semantic_model_entities`, which turns on by itself on DataHub Cloud 2.1.0 and later with Metrics enabled), with `include_column_lineage` on (the default).

**Now:** each metric also has column lineage to the columns of its logical dataset that its measure reads, when a dimension or join key exposes that column. A metric whose measure reads no such column gets an empty column list.

**Action:** none. To turn it off, set `include_column_lineage: false`; this also turns off the logical datasets' column lineage to their tables.

### MicroStrategy: prompted dashboards are answered and read ([#21797](https://github.com/datahub-project/datahub/pull/21797))

**Affected config:** MicroStrategy recipes with `extract_visualization_details` on (the default) that ingest dashboards with prompts.

**Before:** a prompted dashboard's visualizations were refused until their prompts were answered, so they were ingested without visualization details. With `skip_unchanged_objects`, such a dashboard was read again on every run.

**Now:** `answer_dashboard_prompts` (on by default) answers each prompted dashboard's prompts and reads its visualizations, which runs the dashboard against the warehouse, also when `dashboard_instance_resolve_only` is set. Those reads use `warehouse_lineage_sql_timeout_seconds` with a single attempt and count towards `max_consecutive_execution_timeouts`. Not every prompt is answered: optional prompts without a configured answer or default stay unanswered, object, level and value prompts are answered only from their defaults, and a configured element name that is not listed is not used. A dashboard left with an unanswered required prompt still counts as read and is skipped while unchanged; a failed prompt listing, answer or read is tried again next run. With `skip_unchanged_objects`, the first run after upgrading reads every object again.

**Action:** none. To keep prompted dashboards from running, set `answer_dashboard_prompts: false`.

### Tableau: upstream tables are emitted only with `ingest_tables_external` ([#21802](https://github.com/datahub-project/datahub/pull/21802))

**Affected config:** Tableau recipes with `ingest_tables_external: false` (the default).

**Before:** Tableau skipped only upstream tables it reports as external (`isEmbedded: false`) and emitted every other one, replacing the schema and browse paths that the warehouse's own connector had ingested.

**Now:** with stateful ingestion and stale-entity removal enabled (the default), the first Tableau run after upgrading soft-deletes every upstream table it used to emit, including warehouse tables that another connector owns. Soft-delete hides the whole entity, so those tables, with the warehouse connector's schema, lineage and ownership, disappear from search and the UI until that connector runs again. A table the warehouse connector's filters exclude stays hidden. This happens once: later Tableau runs no longer track those tables. If the soft-delete exceeds `fail_safe_threshold` (75% of the previous run's entities), the run fails instead.

Tableau now emits no upstream tables. Data sources still record them as upstreams, but a table that no other connector ingests, such as a CSV or Excel file (platform `external`), no longer exists as an entity and is not shown in the lineage graph.

**Action:** to bring the tables back sooner, run each warehouse connector right after the first Tableau run following the upgrade. If the Tableau run fails on the fail-safe, raise `fail_safe_threshold` for one run. To keep emitting upstream tables from Tableau, including file tables, set `ingest_tables_external: true`.

### MicroStrategy: warehouse upstreams for datasets without report SQL ([#21713](https://github.com/datahub-project/datahub/pull/21713))

**Affected config:** MicroStrategy recipes with `extract_lineage` and `extract_model_lineage` on (both default) whose
dossier, document or report datasets have no SQL lineage: document datasets when
`extract_document_dataset_sql_lineage` is off, report datasets when `extract_report_sql_lineage` is off, and any
dataset whose SQL view could not be read.

**Now:** those datasets get warehouse table and column upstreams from the logical tables that hold their attributes and
facts. When an attribute or fact is in more than one table, no upstream is guessed for it.

**Action:** none. Expect new upstream edges on MicroStrategy datasets after upgrading. To keep the previous output, set
`extract_model_lineage: false`, which also turns off logical table lineage.

### MicroStrategy: projects with an unmapped datasource no longer get project-level warehouse lineage ([#21694](https://github.com/datahub-project/datahub/pull/21694))

**Affected config:** MicroStrategy projects whose datasources include one that the connector does not recognize and that `datasource_platform_mapping` does not map, alongside a supported warehouse.

**Before:** the supported warehouse was used for every dataset in the project, including datasets that read from the unmapped datasource, so those got lineage to tables in the wrong warehouse.

**Now:** such a project has no single project-level warehouse. Logical tables still resolve through their own datasource, and datasets that name their own datasource keep their SQL-view lineage. Other datasets get no SQL-view warehouse lineage, and their previously ingested upstreams stay until they are re-read with a resolved warehouse.

**Action:** add a `datasource_platform_mapping` entry for the unmapped datasource, keyed by its connection or datasource name, so every datasource maps to a platform.

### MicroStrategy: Athena and Teradata warehouse lineage uses two-part table names ([#21694](https://github.com/datahub-project/datahub/pull/21694))

**Affected config:** MicroStrategy projects with an Athena or Teradata datasource.

**Before:** upstream warehouse tables on these platforms were named `database.schema.table`, which never matched the datasets the Athena and Teradata connectors ingest.

**Now:** they are named `database.table`, the shape those connectors use, so the lineage joins. The next run points lineage at the new URNs; the old upstreams were never ingested datasets.

**Action:** none.

### Model plugins that declare a plugin class that cannot be loaded ([#21461](https://github.com/datahub-project/datahub/pull/21461))

A model plugin whose `entity-registry.yaml` names a validator, mutation hook, side effect or
observer class that cannot be loaded now fails to load, and the reason shows in the models section
of `/config`. Previously the plugin loaded without that class, so a validator could silently stop
being applied. Entities defined in a model plugin now also honour `searchGroup` and
`viewUnrestricted` from its YAML; `viewUnrestricted` defaults to false, and a plugin cannot make an
entity it only extends view-unrestricted.

### BigQuery: `dataset_pattern` entries listing several datasets with `|` ([#21430](https://github.com/datahub-project/datahub/pull/21430))

**Affected config:** a BigQuery recipe with `match_fully_qualified_names: true` (the default) and a
`dataset_pattern` allow or deny entry that has no `.` and uses `|`:

```yaml
dataset_pattern:
  deny:
    - "staging|tmp"
```

**Before:** only the first alternative got the project prefix: `.*\.staging|tmp`. The `tmp` alternative
was compared against `<project_id>.<dataset_name>` and matched only when the project ID itself started
with `tmp`. So `tmp` datasets were not denied (in `allow`, they were not ingested), while every dataset
in a project whose ID starts with `tmp` was.

**Now:** the entry becomes `.*\.(?:staging|tmp)`, so in every project, datasets whose names start with
`staging` or `tmp` are denied (or, in `allow`, ingested). Review such entries: datasets they used to miss
are now filtered or ingested.

**Unchanged:** an entry that contains a `.` is still matched as written against
`<project_id>.<dataset_name>`. `^staging_.*` still matches nothing; write `.*\.staging_.*` instead.
This includes an entry with `|` where any alternative has a `.`, such as `a|proj\.b`: it is kept
as written, so its `a` alternative is still matched against the start of
`<project_id>.<dataset_name>`, that is, against project IDs. Write each alternative in full
(`.*\.a|proj\.b`) or split the entry into one per dataset.

### Snowflake: schemas whose names end in `INFORMATION_SCHEMA` ([#21430](https://github.com/datahub-project/datahub/pull/21430))

**Affected config:** any Snowflake recipe for an account with a schema whose name ends in
`INFORMATION_SCHEMA` but is not `INFORMATION_SCHEMA` itself, such as `MY_INFORMATION_SCHEMA`.

**Before:** every recipe got the deny rule `.*INFORMATION_SCHEMA$`, which is matched case-insensitively
against the schema name (or `<database>.<schema>` with `match_fully_qualified_names: true`). It also
matched `MY_INFORMATION_SCHEMA`, so that schema was skipped silently.

**Now:** the rule is `^(.*\.)?INFORMATION_SCHEMA$`. It skips only `INFORMATION_SCHEMA` itself, and
schemas such as `MY_INFORMATION_SCHEMA` are ingested. A recipe that already lists `.*INFORMATION_SCHEMA$`
in `schema_pattern.deny` keeps that entry and still skips them. To keep skipping such a schema, add
it to the deny list, in either matching mode:

```yaml
schema_pattern:
  deny:
    - ".*MY_INFORMATION_SCHEMA$"
```

### OpenLineage endpoint accepts JobEvent and DatasetEvent, and exposes the remaining converter options ([#19736](https://github.com/datahub-project/datahub/pull/19736))

- **(OpenLineage endpoint)** The endpoint now accepts all three OpenLineage event types and exposes the converter's remaining configuration. **(1) `JobEvent` and `DatasetEvent` are supported.** Previously every payload was parsed as a `RunEvent`, so the spec's static-lineage events — a producer describing a job or a table it did not just execute or write — deserialized with a null run and returned `500`. A `JobEvent` now creates the DataFlow, DataJob and lineage edges without a DataProcessInstance, and a `DatasetEvent` creates dataset aspects alone. The event type is taken from `schemaURL`, falling back to the event's shape when a producer omits it. A `JobEvent` patches the job's and flow's info aspects rather than replacing them, so it does not erase what a `RunEvent` stored for the same job. A `DatasetEvent`'s facets are written even when `materialize-dataset` is `false`. **(2) Nine configuration options that the converter supported but the endpoint never passed through are now settable**: `path-specs`, `connections` (per-connection platform instance and env), `lower-case-dataset-urns`, `hive-platform-alias`, `disable-symlink-resolution`, `remove-legacy-lineage`, `include-indirect-column-lineage`, `enhanced-merge-into-extraction`, and `pipeline-name`. `pipeline-name` was previously declared but never wired, so `DATAHUB_OPENLINEAGE_PIPELINE_NAME` silently did nothing. `path-specs` and `connections` take structured values and must be set in `application.yml` rather than through environment variables, because their keys contain characters environment variable names cannot express. **(3) Error handling now covers every event type.** A missing required field (`run.runId`, `job.namespace`, `job.name`, `dataset.namespace`, `dataset.name`) returns `422`, and so does an event that produces no metadata at all, rather than a `201` with nothing stored. **(4) A path spec's `env` now takes effect (endpoint and Spark agent).** It is matched case-insensitively, and the env of the path spec a storage path matches is applied to that dataset's URN; previously a lower-case value was ignored and a matched path spec's env never reached the dataset URN, which always used the global env. **Action:** none — every new option keeps its previous effective default. If you set `env` on a path spec, the matching datasets' URNs now use that env. Deployments spanning multiple accounts, regions or hosts should set `connections` so OpenLineage URNs match what each platform's own connector stamps.

- **(OpenLineage / Spark lineage)** Column-level lineage now records each source column's **own** transformation rather than a transformation shared across every column feeding the same output field. OpenLineage states transformations per (output column, input column) pair, but the converter built one `fineGrainedLineages` entry per output field and gave every input column in it the union of them all. A column that only appeared in a `GROUP BY` was therefore recorded as `DIRECT:IDENTITY` whenever a sibling column produced the value, which reads in the UI as though the output came from that column. The same set of column-to-column edges is emitted as before — only the transformation recorded against each one narrows to what the producer actually declared for it. Note that `transformOperation` is part of the key identifying a fine-grained lineage entry, so entries written by earlier versions are keyed on the old combined value and are **not** updated in place by new events; they remain alongside the new ones, so an edge written before the upgrade shows twice, until the aspect is rewritten. When the job facet carries SQL, each entry's `transformOperation` also holds that SQL, and there is now one entry per input column of an output field rather than one per output field, so a wide job with long SQL stores its SQL more times than before. `include-indirect-column-lineage` is unaffected: when indirect-only columns are excluded there is no entry left to carry their role, so those transformations continue to be folded into the columns that remain. **Action:** none for new lineage. To remove the duplicates on a dataset, rewrite its `upstreamLineage` once: delete the aspect and let the next run rebuild it, or send the job's next events with patching off (`DATAHUB_OPENLINEAGE_USE_PATCH=false` for the endpoint) so the aspect is replaced rather than patched. Re-sending events with patching on does not remove them, because a patch only adds entries.

### OpenLineage facet coverage extended to ten more facets ([#19734](https://github.com/datahub-project/datahub/pull/19734))

- **(OpenLineage)** The converter now reads ten OpenLineage facets it previously discarded, so more metadata arrives from the same events with no recipe change. On **output datasets**, `outputStatistics` and `lifecycleStateChange` become an `Operation` aspect carrying row counts and the operation type, which gives datasets a write history and a freshness signal from OpenLineage alone. On **any dataset**, `dataQualityMetrics` becomes a `DatasetProfile` (row count, size, per-column null and distinct counts), `tags` and `ownership` become the dataset's `GlobalTags` and `Ownership`, `storage`, `datasetType` and `version` become `DatasetProperties` custom properties, and `documentation` becomes an entry in the dataset's `Documentation` aspect, attributed to `urn:li:dataPlatform:openlineage`. The documentation is not written as the dataset's description, so it never replaces the description a connector or a user wrote; each run replaces only its own entry. The dataset page does not show this entry yet, but it is searchable. The documentation patch needs a GMS that includes [#16906](https://github.com/datahub-project/datahub/pull/16906). On the **run**, `nominalTime` (which distinguishes a backfill from a scheduled run), `externalQuery` (the warehouse-side query id, which joins an OpenLineage run to the warehouse's own query history) and `extractionError` become `DataProcessInstance` custom properties; an `extractionError` also logs a warning, because it is the producer reporting that its own lineage is incomplete. On the **job**, `jobType` becomes custom properties (so `BATCH` vs `STREAMING` is finally recorded) and `sourceCodeLocation` becomes an `InstitutionalMemory` link. With patching on (the default for the `/openapi/openlineage` endpoint, opt-in for the Spark agent through `spark.datahub.patch.enabled`), a run's inputs, outputs, parent run link and properties are now written as patches, so they accumulate across the run's events instead of showing only what the last event reported. **Action:** upgrade GMS before or together with any client that sends these patches. An older GMS has no patch support for these run aspects and rejects them, and then the run loses its inputs, outputs and properties. The `sourceCodeLocation` link is always a patch and needs a GMS that includes [#18869](https://github.com/datahub-project/datahub/pull/18869). Clients with patching off are otherwise unaffected. Dataset-level aspects follow the existing schema gating, so they are emitted only when dataset materialization is enabled.

### OpenLineage endpoint enforces authorization and changes its response contract ([#19733](https://github.com/datahub-project/datahub/pull/19733))

- **(OpenLineage endpoint)** The `/openapi/openlineage/api/v1/lineage` endpoint now enforces authorization, changes its success status code, and applies lineage additively. **(1) Authorization is enforced.** The endpoint previously accepted any authenticated token and wrote lineage without checking privileges. It now requires the same privilege as regular ingestion, `Edit Entity`, on the entity types an event touches (DataFlow, DataJob, DataProcessInstance, Dataset) and returns `403` otherwise. `Create Entity` also allows writing an entity that does not exist yet; `Edit Lineage` alone is not enough. **Action:** if your OpenLineage producer authenticates with a non-admin personal access token, grant that user a policy with `Edit Entity` on those entity types, or it will start receiving `403`. **(2) Status codes changed.** Success is now `201` instead of `200`, a malformed payload returns `400` instead of `500`, and an event that is well-formed but cannot be converted returns `422` instead of `500`. Error responses now carry a JSON body with an `error` field. The OpenLineage HTTP transport and Marquez-compatible clients already treat `201` as success. **Action:** none unless you assert on an exact `200`. **(3) Lineage is applied additively.** OpenLineage producers split a run's metadata across `START`, `RUNNING` and a terminal event; the endpoint previously let the last event overwrite the earlier ones, so a producer declaring inputs at `START` and outputs at `COMPLETE` kept only the outputs. Both are now retained. As a consequence job lineage is append-only: an input a job no longer reads keeps its edge until removed by hand. **Action:** set `DATAHUB_OPENLINEAGE_USE_PATCH=false` to restore the previous last-event-wins behaviour. **(4) Event payloads are no longer logged at INFO.** Request bodies, deserialized events and generated proposals moved to `DEBUG`, so table names, column names and SQL text no longer reach shipped logs by default.

### OpenLineage converter correctness fixes ([#18175](https://github.com/datahub-project/datahub/pull/18175))

- **(Spark lineage / OpenLineage endpoint)** Several fixes to the shared OpenLineage→DataHub converter (used by both the Spark agent and the `/openapi/openlineage/api/v1/lineage` REST endpoint). **New metadata now captured:** the standard `TagsJobFacet` and `OwnershipJobFacet` are emitted on the DataJob (#14458 — previously tags were read only from the Airflow run facet and ownership was computed but never emitted); nested schema struct fields are now emitted (as dotted `fieldPath`s, or v2 `[version=2.0]…` fieldPaths when the schema contains `array`/`union` types, matching DataHub's convention); uppercase OpenLineage column types (e.g. `STRING`, `INT` from Trino/JDBC producers) now resolve to the correct DataHub type instead of `NullType`; and `ErrorMessageRunFacet` diagnostics (message / programmingLanguage / stackTrace) are captured as `DataProcessInstance` custom properties on failed runs. **Behavior changes:** (1) the job's `DocumentationJobFacet` description is now written only to the DataJob, not also to the parent DataFlow — a job-level description does not describe the flow, and multi-job flows previously overwrote each other. For Airflow, the DataFlow (DAG) description is instead sourced from the DAG's own description in the Airflow run facet (`run.facets.airflow.dag.description`); non-Airflow producers carry no flow-level description, so their DataFlow entities no longer receive one from a (mis-placed) job facet. (2) a `RunEvent` with `eventType=OTHER` (or no `eventType`) no longer emits a `dataProcessInstanceRunEvent` — it previously produced a `RunResultType.$UNKNOWN` aspect that failed validation and was silently dropped. **Known limitation:** schema extraction is opt-in in the Spark agent (both `spark.datahub.metadata.dataset.materialize` and `spark.datahub.metadata.dataset.include_schema_metadata` must be enabled — off by default), so default users are unaffected by the schema changes. For users who do enable it, a dataset that contains an `array` or `union` column now emits its schema with v2 (`[version=2.0]…`) `fieldPath`s while column-level lineage still references flat field paths, so column-level lineage on those specific datasets may not line up with the schema until CLL is migrated to v2 `fieldPath`s (planned follow-up); flat and struct-only schemas are unaffected. **Action:** none required for most users — the new metadata is additive and recipes need no changes; only note that if you relied on the OpenLineage job description appearing on the parent DataFlow entity, it now appears only on the DataJob.
- **(Spark lineage / OpenLineage endpoint)** Two more output changes from the same converter. (1) A Hive or Glue table read through its storage location (for example an `hdfs://` or `s3://` path) already got a `hive` or `glue` dataset, but its schema was labelled with the storage platform (`hdfs`, `s3`, `file`). The schema now carries the same platform as the dataset. (2) A run whose event names a parent run (the OpenLineage `ParentRunFacet`, for example an Airflow task inside a DAG run) is now linked to that parent run, so the run page shows the run it belongs to. **Action:** none required.

### `gitlab-documents` takes its projects from `repositories`; `repository` is deprecated

The `gitlab-documents` source now reads a list of projects from `repositories` ([PR #21683](https://github.com/datahub-project/datahub/pull/21683)), and can read every project in a `group`. The single-project `repository` option still works and logs a deprecation warning, but it is no longer documented and will be removed.

To update a recipe, replace `repository: group/project` with a list:

```yaml
repositories:
  - group/project
```

`repositories` differs from `repository` in three ways:

- Each project is read from its own default branch unless `branch` is set. `repository` used `main` unless `branch` was set.
- Each project gets a root document, even when `parent_document_urn` is set. With `repository` and `parent_document_urn`, files sat directly under the parent. After the move they sit under the project's root document, which sits under the parent.
- A project that cannot be read is skipped with a warning and the others are still imported. The run fails only when no project could be imported.

Sources created in the UI used to save `repository` and `branch: main`. Editing one in the ingestion form now saves its project to `repositories` and keeps `branch: main`, so it is read as before. If you then add more projects or a group, clear **Branch** so each project is read from its own default branch; otherwise every project must have a `main` branch.

### `tags_to_term` transformer matches full tag names and maps column tags to columns

The `tags_to_term` ingestion transformer has changed in four ways ([PR #21479](https://github.com/datahub-project/datahub/pull/21479)):

- **Tags must be configured by their full name.** Before, the transformer matched only part of a tag's name: the text after the last `.` and before the first `:`. A tag such as `pii.email` matched a configured `email`, and `sensitivity:high` matched `sensitivity`. Now `tags` must list the name exactly as it appears after `urn:li:tag:`, for example `pii.email` or `sensitivity:high`.
- **Terms take the full tag name.** The tag `pii.email` now becomes the term `pii.email`, not `email`. Terms added under the old short names are not removed automatically.
- **Column tags become column terms.** Before, a tag on a column added the term to the whole dataset and left the tag on the column. Now the term is added to that column and the tag is removed from it. Terms already set in the same ingestion run, for example by dbt `meta_mapping`, are no longer dropped.
- **Column tags are mapped only when the source emits the schema.** Column tags are now read from the `schemaMetadata` the source sends in the same run, not from DataHub. A run that does not emit a table's schema no longer maps that table's column tags.

To update a recipe, replace each short name in `tags` with the tag's full name. For example, for the Snowflake tag `urn:li:tag:snowflakedb.snowflakeschema.tag_name:tag_value`, change `tag_name` to `snowflakedb.snowflakeschema.tag_name:tag_value`.

### dbt Cloud test results carry the time the test ran ([#21688](https://github.com/datahub-project/datahub/pull/21688))

- **(Ingestion / dbt)** The dbt Cloud source now stamps each assertion result with the time the dbt test ran (the Discovery API's `executeStartedAt`, or `runGeneratedAt` when that is missing), as the dbt Core source already does. Before, it used the ingestion time, so every ingestion of the same dbt Cloud run added another result to each assertion's history. A test result for which the Discovery API returns neither time is no longer emitted; the ingestion report shows a warning naming the test and counts it under `num_test_results_missing_execution_time`. **Action:** none for most users. Results already ingested keep their ingestion-time stamps, including the duplicates.

### Superset and Preset dataset URNs include `platform_instance` ([#19879](https://github.com/datahub-project/datahub/pull/19879))

- **(Ingestion / Superset, Preset)** If a `superset` or `preset` recipe sets `platform_instance`, its dataset URNs now include the instance (`<instance>.<database>.<schema>.<table>`) and chart inputs point at the new URNs. Dashboards, charts and datasets also now carry a `dataPlatformInstance` aspect, with no instance when `platform_instance` is unset. **Action:** none if `platform_instance` is unset, since those URNs do not change. If it is set, run `datahub migrate dataplatform2instance --platform superset --instance <platform_instance> --entity-types dataset` (`--platform preset` for Preset) before the first ingestion on this version, with `--dry-run` first to preview it. It copies documentation, tags, owners and other aspects from the old dataset URNs to the instance-scoped ones, repoints references to them and soft-deletes the old URNs. Dashboard and chart URNs already carried the instance, so only datasets need it. If several deployments were ingested without `platform_instance`, they shared the same old dataset URNs, so the migration can move them into only one instance. With stateful ingestion enabled, the first run may still exceed `stateful_ingestion.fail_safe_threshold` (75% of entities by default) and report a failure; raise the threshold for that one run.

### Graph edges during a zero-downtime rollback ([#21577](https://github.com/datahub-project/datahub/pull/21577))

This only applies with entity and aspect tolerance on (`UNKNOWN_DATA_TOLERANCE_ENABLED` or
`UNKNOWN_ENTITY_ASPECT_TOLERANCE_ENABLED`, off by default; see
[#20280](https://github.com/datahub-project/datahub/pull/20280)). With it off nothing changes.

Graph edges to entity types only the newer version knows now stay as the newer version wrote them,
including when restore indices re-indexes the aspect. Before, a full re-index of an aspect deleted
them. When the newer version's change removes such an element, the element's edges to known entity
types are removed too; before, they stayed. A search document rewritten during the rollback window,
by a change or by restore indices, still doesn't hold those references: after rolling forward, run
restore indices for the entity types changed or restored during that window to put them back in
search.

While the older version is running, results built from the graph (relationship counts, lineage,
related entities) can therefore include references that entity reads and search leave out. They
agree again after rolling forward and running restore indices as above.

### Databricks metric views as Semantic Models and Metrics ([#21252](https://github.com/datahub-project/datahub/pull/21252))

If you ingest Databricks Unity Catalog metric views (`include_metric_views: true`), they
can now be ingested as Semantic Models and Metrics instead of `Metric View` datasets
([PR #21252](https://github.com/datahub-project/datahub/pull/21252)). The new
`emit_semantic_model_entities` setting works the same way as the Snowflake setting for semantic
views. Left unset, it turns on against DataHub Cloud 2.1.0 or later with Metrics enabled, and
stays off on DataHub Core and on runs with no server connection. When it is on, each metric
view's `Metric View` dataset is replaced by a Semantic Model, one logical dataset per table the
metric view reads, and a Metric per measure. Stateful ingestion removes the old datasets, and
anything added to them in DataHub, such as owners, documentation or glossary terms, is not
moved to the new entities. The `Dimension`, `Measure` and `Window Measure` tags this source added to metric view fields are soft-deleted (hidden) along with the old datasets. Other assets that were tagged with them still reference them. Usage statistics and profiling are no longer collected for metric
views. Lineage from tables, notebooks and Genie agents that read a metric view points at its
logical datasets, and column-level lineage from a measure is dropped. **Action:** on DataHub Cloud, to keep `Metric View` datasets, set
`emit_semantic_model_entities: false` in the Databricks recipe.

### dbt semantic model warning title ([#21745](https://github.com/datahub-project/datahub/pull/21745))

The dbt source's warning for an `emit_semantic_model_entities` request the server refuses is now
titled `emit_semantic_model_entities forced off`, as in the Unity Catalog and Snowflake sources.
It used to be titled
"Cannot emit dbt semanticModel/metric entities". **Action:** if you alert on the old title,
update it.

### Custom environments

DataHub can now accept environment names beyond the built-in ones (`PROD`, `DEV`, `STG` and so
on), such as `PERF` or `EU_PROD`. Administrators register them in **Settings > Environments**, and
assets such as datasets, ML models, containers and pipelines can then use them. See
[Custom Environment](../generated/metamodel/entities/customFabricType.md).

The feature is off by default (`CUSTOM_FABRIC_TYPES_ENABLED=false`), and nothing changes until you
turn it on: existing metadata needs no migration or reindex, and only the built-in environments are
accepted. Turn it on only after every GMS and consumer runs this release, and only once you won't
roll back below it.

**Rolling back:**

- If the feature was never turned on, you can roll back to an earlier release as usual.
- Once custom environments are in use, an earlier release can't read or update the assets that use
  them, so don't roll back below this release.

Treat turning the feature on as a one-time step. If you turn it off again after custom environments
are in use, writes to the assets that use them, including re-ingestion, are rejected until you turn
it back on; those assets can still be read.

The Java `FabricType` enum and the Python `FabricTypeClass` still list only the built-in
environments. If your own code reads an asset's environment through them, a custom value reads as
`$UNKNOWN` in Java; read the value as a string instead, for example with the `getEnv()` methods of
the Java URN classes.

### Misspelled environments in Spark and OpenLineage settings now fail instead of becoming a default

This is a behaviour fix. The Spark lineage agent and DataHub's OpenLineage endpoint used to replace
an unrecognized environment with a default and only logged a warning. A misspelled value such as
`env = staging` (the built-in value is `STG`) became `PROD`, or, for a per-connection `env`, the
job's environment, so lineage was recorded under the wrong environment and only the agent's log
pointed at the mistake. Now the value is used as written, in uppercase, and DataHub rejects the
metadata with an error that names the environment if it is neither a built-in environment nor a
registered custom environment. If lineage from Spark or OpenLineage stops appearing after the
upgrade, check these settings for a misspelled environment and correct it:

- `spark.datahub.metadata.dataset.env`
- `spark.datahub.metadata.dataset.connections."<namespace>".env`
- `datahub.openlineage.env` and `datahub.openlineage.commonDatasetEnv` (OpenLineage endpoint)

A value that isn't shaped like an environment name at all, such as one containing `-`, is still
ignored as before and falls back to the default.

### Writes that fail validation are no longer reported as successful ([#21458](https://github.com/datahub-project/datahub/pull/21458))

Some writes that could not be accepted, for example for a dataset whose environment is not a known
value, or with a change type the aspect does not support, were dropped while the request still
reported success. These now fail with an error that names the write and the reason:

- A Rest.li `ingestProposal` call now fails with HTTP 400. Previously it answered `success`. The same
  applies to an `ingestProposalBatch` call in which every write is rejected, and to a batch sent to
  the OpenAPI v1 `/entities` endpoint in which every write is rejected.
- A batch in which only some writes are rejected still saves the others. The Rest.li response lists
  the rejected ones after `success`. The OpenAPI v1 `/entities` response does not: it returns only
  the URNs it saved, so a client cannot tell a rejected write from one that changed nothing. Use
  Rest.li or the OpenAPI v3 endpoint, which rejects the whole batch, when you need to know.
- UI and GraphQL edits, such as adding an owner, a tag or a description, moving a glossary term, or
  changing embeds or user settings, now show an error instead of appearing to succeed. The
  `patchEntity` mutation already reported such a write as failed; its error now gives the reason.
- When metadata change proposals are read from Kafka one at a time (batch consumption turned off),
  a rejected write now goes to the failed metadata change proposal topic instead of being logged as
  processed.
- A Rest.li write for an entity type the server does not know, and a synchronous Rest.li write with
  an unsupported change type, now fail with HTTP 400 instead of HTTP 500.

Ingestion recipes and scripts now report a rejected write as a failure when it is sent on its own
or when every write in its batch is rejected. A rejected write that shares a batch with accepted
ones is reported by the Python SDK, as described below. Upgrade and bootstrap
jobs are not affected.

### Ingestion reports writes the server rejected in a batch ([#21582](https://github.com/datahub-project/datahub/pull/21582))

With the default settings, ingestion sends writes to DataHub in batches. When DataHub saves a batch
without some of its writes, it lists the rejected ones in its response. The Python SDK and the
`datahub-rest` sink used to ignore that list, so these writes were missing from DataHub with no sign
in the ingestion report.

They are now reported:

- The `datahub-rest` sink adds each rejected write to the ingestion report, against its workunit,
  and no longer counts it as written. A rejection it cannot match to a record gets one report entry
  for its request, and no record of that request is counted as written.
- In the sink's `SYNC` mode, a record that fails to be written is now reported as a failure, as in
  the other modes, so a run with such failures no longer succeeds.
- A request DataHub refuses because it can accept none of its writes still fails the run, as before.
  In `ASYNC_BATCH` mode only the records of that request are failed, and the rest of the batch is
  still sent. The report has one entry per refused request with the server's message.
- `DataHubRestEmitter.emit_mcps` now sends the remaining requests of a call after one DataHub
  refuses, and then raises that request's error. Previously it stopped at the refused request, so
  more writes of the call are now saved.
- `DataHubRestEmitter.emit_mcps` logs a warning that lists the rejected writes.

For this release, writes left out of a saved request are reported as warnings, so a run that succeeded before still succeeds. To
report them as failures, and have `emit_mcps` raise `RejectedProposalsError`, set the environment
variable `DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS=true`, or set
`fail_on_rejected_proposals: true` in the `datahub-rest` sink config or the client config. A later release will make failure
the default. Older DataHub servers do not list rejected writes, so nothing changes with them.

### Kafka Connect: conflicting Confluent Cloud settings now fail

A Kafka Connect recipe whose `connect_uri` names a different Confluent Cloud environment or
cluster than `confluent_cloud_environment_id` and `confluent_cloud_cluster_id` now fails
validation ([PR #19154](https://github.com/datahub-project/datahub/pull/19154)). Previously
this only logged a warning and the ids were ignored. DataHub now uses the ids to link each
connector to its page in the Confluent Cloud console, so a mismatch would produce links to
the wrong cluster. To fix the recipe, make the ids match `connect_uri`, or remove
`connect_uri` and let DataHub build it from the ids. A `connect_uri` that does not name an
environment and cluster, such as a proxy address, is still accepted alongside the ids.

### A PATCH on a missing entity is authorized as a create ([#21600](https://github.com/datahub-project/datahub/pull/21600))

A PATCH that targets an entity that does not exist yet is now authorized like an UPSERT: it needs the privilege to create that entity. Before, it always needed the privilege to edit it. A PATCH on an existing entity still needs the edit privilege, so create-only principals still can't change existing entities. A PATCH on a schema field always needs the edit privilege, because a column usually isn't stored as its own entity.

For most entity types, creating needs **Create Entity** or **Edit Entity**, so principals with only Create Entity can now create an entity with a PATCH, as they already could with an UPSERT. A few types have their own create privilege that the edit privilege doesn't include. For these, a PATCH that creates the item now needs the create privilege:

| Entity              | Can still edit an existing one | Now needed to create one with a PATCH                                        |
| ------------------- | ------------------------------ | ---------------------------------------------------------------------------- |
| Ingestion source    | Edit Entity                    | Manage Ingestion                                                             |
| Structured property | Edit Entity                    | Manage Structured Properties                                                 |
| User                | Update Users & Groups          | Create Users & Groups, Manage Users & Groups, Create Users or Update Users   |
| Group               | Update Users & Groups          | Create Users & Groups, Manage Users & Groups, Create Groups or Update Groups |

**Action:** if a service account creates any of these with a PATCH, grant it the create privilege listed above. An UPSERT of the same item already needed it.

### Vertex AI pipelines show every step ([#21614](https://github.com/datahub-project/datahub/pull/21614))

The Vertex AI source now shows a pipeline as it is defined and as it ran. This applies only when `include_pipelines` is on (the default).

- Some records from earlier versions remain: task runs with 1970 times, task runs for steps that never started, and merged records, where steps with the same name in different sub-pipelines, or passes of a loop, wrote over each other. This release does not remove these records, and stale entity removal does not either.
- Nested tasks (inside exit handlers, conditions, loops and sub-pipelines) appear as new entities, so pipelines look bigger than before.
- Task runs show their outcome as Vertex AI reports it. On the next ingestion, a task run written by an earlier version gets a start event at the time the task started and an end event at the time it ended, carrying the Vertex AI state (for example `SUCCEEDED` or `CANCELLED`). A task served from the cache now counts as a success, and a cancelled task counts as skipped. The end event that an earlier version wrote at the task's create time stays in the run's history as an earlier entry.
- Pipeline runs change their type from Task Run to Pipeline Run when they are next ingested, so a search or filter on Task Run no longer returns them.
- A top-level task whose pipeline definition gives it a display name, and its task runs, now show that name instead of its step key. URNs do not change.
- Task lineage links are only ever added. A link stays after a pipeline stops using a table. This release does not remove it, and stale entity removal does not either. On versions before this release, set `incremental_lineage: true` to stop them from erasing links.
- Task lineage is now written only as lineage edges. In the GraphQL API, the `inputOutput` lists of a Vertex AI task (`inputDatasets`, `outputDatasets` and `inputDatajobs`) are no longer filled: they are empty for a task first written by this release, and keep what an earlier version wrote for an older task. This release does not clear those older lists, and stale entity removal does not either. Read a task's inputs and outputs from its lineage instead.

**Action:** none for most users. If you read a Vertex AI task's inputs and outputs from the GraphQL `inputOutput` lists, read them from its lineage instead.

### Vertex AI pipeline-backed custom jobs move under their task runs ([#21615](https://github.com/datahub-project/datahub/pull/21615))

This applies only when `include_pipelines` is on (the default).

- A pipeline-backed custom job (a custom job that a pipeline task ran) no longer appears in the Training Jobs folder. It keeps its Training Job type, so a search by type still finds it. It appears under the task run that ran it. Some jobs get no record there: see the Vertex AI connector page for the conditions.
- Jobs ingested before this change stay in the Training Jobs folder. Those the connector lists, up to `max_training_jobs_per_type`, are also linked to their task runs only when the same ingestion reads the pipeline run that ran them and finds their task in it. This release does not remove them from the folder, and stale entity removal does not either.
- With `include_pipelines: false`, nothing changes for pipeline-backed jobs.

**Action:** none.

### Vertex AI pipeline task runs link to the model versions they make and use ([#22182](https://github.com/datahub-project/datahub/pull/22182))

This applies only when `include_pipelines` is on (the default). The model links also need the models of the project to be ingested.

- A pipeline task run now links to the model versions it produced and the model versions it used. A version shows the task run that produced it as its source run, unless an AutoML training job read in the same run names it as its output: that job stays its source run, and the producing step still lists the version as an output. A pipeline source run that an earlier run stored is replaced when a later run picks another producer or an AutoML training job names the version, and kept when a run picks none, unless that run finds it tied with another step that also ran while the version was created: the version then names no source run. A reference by alias, `default` or no version counts as a use only when the version it resolves to was created before the step started. A task run links to a Vertex AI dataset only when an AutoML training job read in the same ingestion, project and region used it. A model or dataset in another project or region is not linked.

Two changes apply whatever `include_pipelines` says:

- When an AutoML job config cannot be parsed, the Vertex AI datasets still listed in the job's region are kept for that run.
- The model-side "used by" links (`downstreamJobs`) that earlier versions wrote from pipelines are removed. They named task runs that were never written, and a producer was listed as a user. A model version or model group loses them the next time the ingestion writes it.

**Action:** none. Expect new links on pipeline task runs and model versions. Read the model links of a task run from its lineage, not from the "used by" list of a model version or model group.

### Vertex AI experiment runs link to model versions ([#22383](https://github.com/datahub-project/datahub/pull/22383))

This applies only when `include_experiments` is on (the default). The model links also need the models of the project to be ingested.

- The executions of an experiment run now link to the model versions and Vertex AI datasets they name. Inputs and datasets follow the same rules as pipeline task runs (see the entry above); an output links only to a model version it names exactly, by version number. An execution is never shown as a version's source run. Earlier versions wrote a separate model entity named after each model an execution named as an input; those are no longer written.

**Action:** if the ingestion already ran with stateful ingestion, none: its first run without failures soft-deletes the old experiment model entities, unless the removal trips the fail-safe threshold; see the upgrade note. Otherwise, soft-delete them by hand. The upgrade note on the Vertex AI connector page shows how to find them, and when stateful ingestion removes them later or not at all. Expect new links on experiment runs.

### Hard delete also removes the assertions that check a deleted dataset

Hard-deleting a dataset or data job now also hard-deletes the assertions that check only it, with
their run history, right after the dataset. This widens what Delete Entity allows: the caller needs
only Delete Entity on the dataset, not Edit or Delete Entity on its assertions. If one of those
assertion deletes fails, the delete request fails and the assertions not yet deleted are left. If
the dataset is re-created with the same URN while its assertions are being deleted, the deletes stop
and the rest stay with the new dataset.

One delete removes at most `hardDelete.dependents-in-request-limit` assertions (default `100`)
inside one request. Above that limit, `hardDelete.graph-reference-over-limit` decides: `SKIP`
(default) deletes the dataset and leaves all of its assertions, `REFUSE` rejects the delete. An
assertion created a few seconds before the delete may be missed.

The `assertion-entity-not-found` consistency check hard-deletes an assertion whose target entity
does not exist. When the fix runs from system-update or `POST /openapi/operations/consistency/fix`,
it checks again first and skips an assertion whose target exists again; a fix sent to `/fix-issues`
may skip that re-check. In system-update it is on by default (`active`); set
`SYSTEM_UPDATE_ENTITY_CONSISTENCY_ASSERTION_ENTITY_NOT_FOUND_MODE=dry-run` to only report them or
`disabled` to turn it off.

Regular system-update runs usually do not find leftovers: once its consistency step has finished a
run, later runs check only assertions whose key aspect was written after the previous run finished
and more than `SYSTEM_UPDATE_ENTITY_CONSISTENCY_GRACE_PERIOD_SECONDS` (default 4 hours) ago, and
deleting a dataset does not rewrite its assertions. Assertions are now also in system-update's full
scan, which checks every assertion written more than the grace period ago. The full scan runs on the
first system-update of each calendar month (UTC) and on every run with
`SYSTEM_UPDATE_ENTITY_CONSISTENCY_REPROCESS=true`, but only while the orphan check is not `disabled`
(`SYSTEM_UPDATE_ENTITY_CONSISTENCY_ORPHAN_MODE`, default `active`).

To remove leftovers from before this upgrade, set `SYSTEM_UPDATE_ENTITY_CONSISTENCY_REPROCESS=true`
for one system-update run, then unset it, because every run with it set repeats the full scan of all
listed entity types. Instead, you can call `POST /openapi/operations/consistency/fix` (needs the
Manage System Operations privilege) with
`{"entityType": "assertion", "checkIds": ["assertion-entity-not-found"], "dryRun": false}`, and
repeat it with the returned `scrollId` until none is returned.

Set `DATAHUB_HARD_DELETE_DELETE_DEPENDENTS_ENABLED=false` to turn the cascade off.

### Sigma custom SQL lineage no longer uses the Sigma recipe's `platform_instance` ([#21454](https://github.com/datahub-project/datahub/pull/21454))

Warehouse tables read by Sigma custom SQL (Data Model elements and workbook charts) now get the
connection's `platform_instance` from `connection_to_platform_map`, and none when the connection
has no entry. Before, they took the Sigma recipe's own `platform_instance`, unlike every other
Sigma lineage path. If your warehouse connector uses the same instance name as your Sigma recipe
and custom SQL lineage disappears, set `platform_instance` on that connection in
`connection_to_platform_map`.

### Sigma Data Model custom SQL column lineage needs upstream schemas in DataHub ([#21454](https://github.com/datahub-project/datahub/pull/21454))

Column lineage for Sigma Data Model elements built from custom SQL now uses the upstream tables'
schemas from DataHub. Custom SQL that reads more than one table, or uses `SELECT *`, gets column
lineage only when every table it reads is already ingested in DataHub; before, some of its columns
got lineage without them. Lineage from these elements to their warehouse tables is now labelled
`TRANSFORMED` instead of `VIEW`. In the ingestion report, `dm_customsql_columns_resolved` and
`dm_customsql_columns_unresolved` replace `dm_customsql_aggregator_invocations`,
`dm_customsql_aggregator_invocation_errors`, `dm_customsql_fgl_downstream_unmapped`,
`dm_customsql_col_mapping_via_columnid` and `dm_customsql_col_mapping_columnid_rejected`.
**Action:** ingest your warehouse before Sigma, with a Sigma recipe that can reach DataHub.

### Python SDK: `Chart` writes input datasets as `inputEdges`; `Dashboard` reads and clears its deprecated fields ([#21896](https://github.com/datahub-project/datahub/pull/21896))

**Affected:** code and ingestion sources that build a chart with the Python SDK v2 `Chart` and set its input datasets (`input_datasets=`, `set_input_datasets`, `add_input_dataset`, `remove_input_dataset`), and anything that reads the emitted `chartInfo` aspect directly.

**Now:** these write `chartInfo.inputEdges` and clear the deprecated `chartInfo.inputs`. `Chart.input_datasets` reads both fields, `inputEdges` first. Lineage in DataHub is the same: the server records both fields as the same `Consumes` relationship. Connectors built on the SDK `Chart` (Looker, QuickSight, Cube, ThoughtSpot, Omni) now emit `inputEdges` too.

The deprecated GraphQL field `ChartInfo.inputs` is built only from `chartInfo.inputs`, so it is now empty for these charts; the UI does not use it.

`Dashboard` already wrote `datasetEdges` and `chartEdges`. Now `Dashboard.input_datasets` and `Dashboard.charts` also read the deprecated `dashboardInfo.datasets` and `dashboardInfo.charts`, and the setters (`set_`, `add_`, `remove_`) move those entries into the edges and empty the deprecated fields. Before, a dashboard loaded from DataHub with only the deprecated fields read back empty, and removing an entry stored there did not remove its lineage.

**Action:** none, unless you read `chartInfo.inputs` (or the GraphQL `ChartInfo.inputs` field) yourself; read `inputEdges`, or the chart's `Consumes` relationships, instead. Likewise, if you read `dashboardInfo.datasets` or `dashboardInfo.charts`, read `datasetEdges` or `chartEdges` instead.

<!--

## <version number>

### Breaking Changes

- **(GMS / Validation)** Aspect constraints enforced by `FieldPathValidator` (schema field paths), `FormPromptValidator` (form prompt-id uniqueness), `LifecycleStageValidator`, `PolicyFieldTypeValidator`, `LogicalParentFieldPathValidator`, and `ServiceDefinitionLargeStringValidator` now also apply to **PATCH** writes of the corresponding aspects. These still use the standard aspect validator hooks (`validateProposedAspects`); `PATCH` is included in each validator's `supportedOperations`, and the values carried by the patch's own `add`/`replace` operations are checked. Previously PATCH writes bypassed these validators entirely. Patch `remove` operations and values already stored on the entity are not re-validated. **Action:** none for valid data; a patch that now fails was writing a value an equivalent upsert would already have rejected.

- #13726: Default search results per page (new: 5000, old: 10000) can be configured with environment variable `ELASTICSEARCH_LIMIT_RESULTS_API_DEFAULT`
- #13726: Maximum lineage visualization hops (new: 20, old: 1000) can be configured with environment variable `ELASTICSEARCH_SEARCH_GRAPH_LINEAGE_MAX_HOPS`
- #15044: If using the new system-update sqlSetup, the system-update job must be granted privileges to create users, databases, and tables.
- #15512: Assertion related data models will enforce strict urn validation including selective existence, format, and supported entity types. This may impact
          existing assertions which would need to be removed from the system.

### Known Issues

### Potential Downtime

### Deprecations

- **(Ingestion SDK)** `SourceReport.report_warning()` is deprecated in favor of `warning()`. Existing callers should migrate. The method will be removed in a future release.
- **(Ingestion SDK)** `SourceReport.report_failure()` is deprecated in favor of `failure()`. Same timeline.

### Other Notable Changes

- **(Ingestion / system sources)** The bootstrapped `datahub-gc` and `datahub-documents` ingestion sources now default to the `bundled` CLI version when no version is supplied, so they always run the CLI shipped in the executor image and install nothing at run time; previously they fell back to the server's `defaultCliVersion`. **Action:** none for the standard images, which bundle both sources. Helm chart deployments are unaffected for now, since the chart always injects `defaultCliVersion` as `ingestion.version` for these sources; a chart follow-up will switch them to `bundled`. Custom executor images built without the bundled venvs must either add them or keep setting an explicit, pinned CLI version via `DATAHUB_GC_BOOTSTRAP_VALUES` / `DATAHUB_DOCUMENTS_BOOTSTRAP_VALUES`, e.g. `'{"ingestion":{"version":"1.7.0.20"}}'`; avoid `latest`, which changes underneath you between runs.
- #13726: Removed dgraph from tests
- #13942: Upgraded secret encryption to AES-256-GCM. Recreate tokens take advantage of the new algorithm.
- #13898: Deprecated DropWizard metrics, enabled Micrometer & Prometheus endpoint
- #14162: Added fields to SystemMetadata updating the MCP Avro schema which can affect users of external schema registries with mixed version deployments.

-->

This file documents any backwards-incompatible changes in DataHub and assists people when migrating to a new version.

## Unreleased

:::info

Nothing in this section has shipped yet. If you are upgrading to a released version, start at
that version's heading below.

:::

Draft release notes for the upcoming version. Add entries here as breaking changes, deprecations, and notable fixes land on `master`; promote this section to a versioned heading (for example `## v1.10.1` or `## v1.11.0`) at release cut.

Requirements:

- CLI / Python SDK: (TBD)
- Helm Chart: (TBD)

### Breaking Changes

- [#18670](https://github.com/datahub-project/datahub/pull/18670) **(Ingestion / Power BI)** ODBC lineage now uses the table names each platform's own DataHub source produces. Some upstream links change, some are now skipped with a warning, and some platforms get ODBC lineage for the first time. The full rules are in [ODBC hierarchical navigation](https://docs.datahub.com/docs/generated/ingestion/sources/powerbi#odbc-hierarchical-navigation).

  - **BigQuery, Snowflake, Postgres, MSSQL, Redshift, Databricks, Db2, Informix:** a table missing its schema level is skipped with a warning instead of getting an incomplete name. Databricks no longer emits `spark.<schema>.<table>` for the Simba Spark driver, and a configured `metastore` now prefixes the catalog.
  - **Oracle:** `schema.table`, or `database.schema.table` when `default_database` is set. In navigation, a table missing its schema is skipped with a warning. A one-part `dsn_to_database_schema` value is now a database, never the schema, so an unqualified table in an `Odbc.Query` on that DSN loses it (`sales.orders` becomes `orders`) and gets a warning, as native Oracle queries do.
  - **Athena:** `database.table` instead of `catalog.database.table`, keeping the server's `platform_instance`.
  - **Athena overrides:** `athena_table_platform_override` now applies to navigation too, matches names regardless of case, and also applies when the Athena server has a `platform_instance`, which the target URN does not keep. New `platform_instance` and `env` fields name the target's instance and environment. Overridden lineage is kept only if the target platform is in `dataset_type_mapping`, and overrides that never match are reported once per run.
  - **MySQL, Teradata:** `database.table`. A table whose navigation shows a different schema level is skipped with a warning, and `Schema + Table` navigation, previously skipped, now emits `schema.table`.
  - **ODBC SQL queries:** Oracle, MySQL, Teradata and Hive queries now follow the same rules, so for example `employees.bank.transactions` becomes `bank.transactions`. `Odbc.Query` is always parsed as SQL, so `UNION` queries get lineage for every side, and SQL that resolves no tables gets a "No upstream tables found in native SQL" warning.
  - **Newly emitted:** ODBC lineage to MSSQL through its own `Sql` entry of `dataset_type_mapping`, to Informix, Teradata and Db2 (Db2 through navigation only) through the `Odbc` entry, and navigation that was skipped for a missing level that `dsn_to_database_schema` can now supply.
  - **Config:** DSN names match regardless of case, and `dsn={My DSN}` matches the key `My DSN` as well as `{My DSN}`. Keys that differ only in case or braces but map to different values, and empty `dsn_to_database_schema` parts such as `project.`, now fail validation.
  - **Other platforms:** unchanged.

  Lineage written by earlier runs is not removed: a table that is now skipped keeps its old upstream links, and with `incremental_lineage: true` a table whose upstream name changed keeps both links.

  **Action:**

  - For each DSN named in a "Can not determine qualified table name", "Cannot build two-tier ODBC table name" or "Cannot map Spark ODBC catalog to Databricks" warning, add the missing level with `dsn_to_database_schema`, for example `my_dsn: analytics.public`.
  - For each DSN named in an "Oracle ODBC query lineage missing schema" warning, write its `dsn_to_database_schema` value as `<database>.<schema>` or set `default_schema` under `server_to_platform_instance`.
  - Fix mapping keys or empty values that now fail validation.
  - If an Athena override's target is ingested under a `platform_instance` or another `env`, set them on the override. With a custom `dataset_type_mapping`, include the target platform.
  - To drop outdated upstream links, remove the lineage of the affected Power BI tables, then re-run ingestion.

- [#21648](https://github.com/datahub-project/datahub/pull/21648) **(Ingestion / Omni)** Owners of Omni dashboards and charts are now DataHub users named by the owner's lowercased email address (for example `urn:li:corpuser:jane.doe@example.com`) instead of Omni's internal user ID, so they match users provisioned through SSO. The source looks up emails once per run through the Omni users API, which accepts only Organization API keys. If the key may not read users, as with a personal access token, owners stay as Omni user IDs. If the lookup fails for another reason, that run leaves ownership unchanged. The rest of ingestion is unaffected either way. The previous ID-based user entities stay in DataHub but are no longer referenced. **Action:** ingest with an Organization API key to get email-based owners. Set `lowercase_owner_emails: false` if your DataHub user IDs keep the email's original case, or `resolve_owner_emails: false` to keep the previous behaviour.
- [#21608](https://github.com/datahub-project/datahub/pull/21608) **(Ingestion / Qlik Sense)** The `type` property of Qlik space and stream containers now holds the space type, such as `managed`, `shared` or `stream`, instead of the Python enum name, such as `SpaceType.MANAGED`. URNs and other metadata are unchanged. **Action:** after the next Qlik Sense run, update any saved search or filter that matches the old `SpaceType.<TYPE>` values.

- [#21608](https://github.com/datahub-project/datahub/pull/21608) **(Ingestion / Qlik Sense)** The user in the created and last-modified details of Qlik apps and sheets is now the same user the owner of the app or sheet is, taken from the Qlik user's name, instead of a user built from the raw Qlik user id. When the name can't be read it is the unknown user. **Action:** none, unless you filter or report on the old id-based users.

- [#21260](https://github.com/datahub-project/datahub/pull/21260) **(GMS / Search V3 semantic search)** With Search V3 write on (`ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED`), a `semanticContent` write that adds or changes the vectors of an embedding profile is rejected when the entity type is not enabled for semantic search (outside the primary search group and not in `ELASTICSEARCH_SEMANTIC_SEARCH_ENTITIES`), the model is not in `semanticSearch.models`, or a vector does not have that model's `vectorDimension`, whether the write comes from the embedding service or from an ingestion connector. Search V3 would have dropped those vectors from the index while the aspect kept them. Removing a profile is always allowed, and the removal reaches the index. The V3 `embeddings` mapping no longer creates fields on its own: only configured models and their profile fields are searchable. When a Search V3 index is rebuilt, embedding profiles for models that are no longer configured are left out of the new index. A rebuild while semantic search is disabled leaves stored profiles in place. Until that rebuild they stay in the index and stay searchable, because a live write drops the key instead of clearing it. **Action:** add a model to `semanticSearch.models` before writing embeddings for it. An existing Search V3 index does not gain `dynamic: false` or a new embeddings profile key until system update runs with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`. That rebuild backfills the profile from the stored aspects. Enabling a model does not change the mapping on its own, and a metadata-only write does not fill chunks the index never stored. Documents that are never written again stay without that profile until the rebuild. To drop embeddings for a model you remove, run the same rebuild. A model's embeddings written before this change stay in the stored aspect.

- [#21260](https://github.com/datahub-project/datahub/pull/21260) **(GMS / semantic search)** Semantic content bindings (`semanticSearch.profiles.bindings`) now list the fields that make a profile stale under `triggers`, and can list further fields the embedding reads without making it stale under `includes`. An external binding is declared with `external: true`. GMS fails to start with a binding in the older shape, where aspect names sit directly under the binding name. **Action:** none if you use the shipped bindings. For a custom binding, move its aspect paths under `triggers`, and replace `external: {}` with `external: true`.

### Known Issues

### Potential Downtime

### Deprecations

- [#21356](https://github.com/datahub-project/datahub/pull/21356) **(Ingestion / REST emitter)** Emitting a `MetadataChangeEvent` with `DatahubRestEmitter` or `DataHubGraph` (`emit` or `emit_mce`) is deprecated and will be removed in a future release. **Action:** emit `MetadataChangeProposalWrapper` instead.

- [#21356](https://github.com/datahub-project/datahub/pull/21356) **(Ingestion / file source)** Reading `MetadataChangeEvent` records with the `file` source is deprecated and will be removed in a future release. The run report shows a warning for each file that contains them, so `datahub ingest --strict-warnings` over such a file now exits non-zero. **Action:** rewrite the file as MCPs, for example by running it through the `file` source into the `file` sink.

### Other Notable Changes

- [#20492](https://github.com/datahub-project/datahub/pull/20492) **(Sigma ingestion)** A Data Model column whose formula names a warehouse table the element reads, such as `[ORDERS/Order Id]`, now gets column lineage to that table's column, even when the column is calculated or renamed. The column name comes from Sigma's column id when the formula is just that ref; otherwise it is derived from the display name (`Order Id` -> `order_id`) at confidence 0.5, and only on platforms whose identifiers are lowercased (Snowflake), since the derived case is a guess. No edge is emitted when the name could mean something else the element reads (another table, a Sigma Dataset on another source, another Data Model's element, or a source whose name could not be looked up, including a Data Model this run did not load), or for a three-part `[Element/Relationship/Column]` ref, or when the derived name could not be a column (`Revenue (USD)`); these are counted under `data_model_element_fgl_warehouse_table_name_declined`. Refs resolved this way no longer count under `data_model_element_fgl_cross_dm_deferred`, so that counter can drop. No new API calls. **Action:** none. Expect more column lineage on some Data Model elements.

- [#21356](https://github.com/datahub-project/datahub/pull/21356) **(Ingestion / file source)** The `file` source now turns each `MetadataChangeEvent` it reads into one MCP per aspect, so transformers and sinks receive MCPs only. A `file` sink fed from it writes MCPs, and a custom transformer that handles only MCEs no longer sees these records. `datahub check metadata-file --rewrite` therefore rewrites an MCE file as MCPs, and its `--unpack-mces` flag has no effect. `datahub check metadata-file` now counts MCPs (one per aspect) instead of MCEs in its summary and lists the report warnings under it. An MCE with no aspects is skipped with a warning. An MCE that cannot be converted, such as one with an invalid URN, is reported as a failure for that record and the rest of the file is still read. The `aspect` option now applies to these MCPs too, so it ingests only the matching aspect from an MCE instead of the whole MCE; without it, the stored aspects are the same. With the `datahub-rest` sink in `SYNC` or `ASYNC` mode, each of those MCPs is its own request, so the timeline shows one change per aspect instead of one per MCE. **Action:** none, unless a custom transformer expects MCEs from a file or a recipe sets `aspect` over an MCE file and relies on the whole MCE being ingested.

- [#21356](https://github.com/datahub-project/datahub/pull/21356) **(Ingestion / REST emitter)** `DatahubRestEmitter` and `DataHubGraph` now send a `MetadataChangeEvent` as its MCPs in one batch request, through the same endpoint the emitter uses for MCP batches, instead of posting it to `/entities?action=ingest`. The `datahub-rest` sink does the same in `SYNC` and `ASYNC` mode; the default `ASYNC_BATCH` mode already sent MCPs. The stored aspects are the same. MCEs now follow the emit mode like MCPs do: `emit_mce`, and `emit` without `emit_mode`, use the emitter's `default_emit_mode` or the `DATAHUB_EMIT_MODE` environment variable (default `SYNC_PRIMARY`) instead of always writing synchronously. In the sink's `ASYNC` mode, GMS writes MCE aspects asynchronously, so a validation or database error for them no longer shows in the run report. An MCE is no longer written all-or-nothing: if GMS rejects one aspect, others from the same MCE may already be stored. An MCE with no aspects is no longer sent at all. **Action:** none, unless you rely on an MCE being written atomically.

- [#22524](https://github.com/datahub-project/datahub/pull/22524) **(Ingestion / REST sink)** An ingestion whose last requests DataHub refuses now shows as failed, with the failures in its report. Before, it showed as succeeded, although the exit code was already an error. **Action:** none. If an ingestion starts to show as failed, look at the sink failures in its report.

### Environment Variables

## v1.10.0

Requirements:

- **(System update / search backend)** Graph, timeseries, system-metadata and usage-event indices can
  be moved to a second search cluster without downtime, on OpenSearch and Elasticsearch alike: set
  `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_TARGET_CLUSTER` to a cluster declared under
  `ELASTICSEARCH_CLUSTERS_*`, deploy (writes are mirrored and system-update copies and verifies the
  history), wait for the family's migration row to reach `VERIFIED`, then flip
  `ELASTICSEARCH_COMPONENT_CLUSTER_<FAMILY>` in a later deploy. Usage events on Elasticsearch are
  copied per data-stream generation and adopted through the data stream modify API. See the
  "Moving a non-entity index family to another cluster" section of `docs/deploy/environment-vars.md`.
  **Action:** none; off by default.
- CLI / Python SDK: 1.9.0.3
- Helm Chart: 1.1.16

### DataHub's MCP server is on by default (`MCP_SERVER_ENABLED`)

**Affected:** deployments that upgrade GMS to v1.10.0 without setting `MCP_SERVER_ENABLED`.

**Now:** `MCP_SERVER_ENABLED` defaults to `true` on GMS, so the UI shows the MCP settings page under
Settings and the Connect AI Tools home page module, and `datahub-ai-service` serves `/mcp`. Quickstart
runs `datahub-ai-service`, so MCP works there with no extra steps. The Helm chart sets the variable
itself, from `global.datahub.ai.enabled` and `global.datahub.ai.mcpServer.enabled`. Both default to
`true` from chart 1.1.14, so upgrading the chart deploys `datahub-ai-service` and serves `/mcp`. To
keep it off, or to run images older than v1.10.0 on that chart, set `global.datahub.ai.enabled: false`.

**What to do:** if you deploy GMS yourself and don't run `datahub-ai-service`, either run it or set
`MCP_SERVER_ENABLED=false` on GMS, so the UI doesn't offer an MCP address that nothing serves. Admins
can also turn MCP off without a restart in Settings.

### Search V3 long queries run a no-fuzzy rung first

System update now writes version 20 of the shipped search templates. With Search V3 keyword reads on, a full-text search of four or more tokens runs `urn:li:searchTemplate:fulltext-plain` before `urn:li:searchTemplate:fulltext`. That template is `fulltext` with zero fuzzy edits, so none of its words get a typo-tolerant clause. If it finds a hit, the page is served from it and the fuzzy query does not run. A long query that also matched a near spelling of one of its words can therefore return fewer results than before, and its total can be smaller. A long query with no hit continues to `fulltext`, which matches near spellings as before. Lineage pages follow the same ladder. Scroll, browse, and queries of fewer than four tokens are unchanged.

**Action:** none for the shipped templates. A custom template whose ladder reaches `light` also runs `fulltext-plain` for long queries.

### Search V2 entity indices are rebuilt once to drop stored embeddings

The V2 search indices (for example `datasetindex_v2` and `documentindex_v2`) no longer hold embedding vectors. Only the `*_semantic` indices do, and semantic search reads only those. Before, the vectors were also written to the V2 index. On Elasticsearch 8 that made writes fail with `doesn't support indexing multiple values` for entities whose text split into more than one chunk, and left those documents out of the V2 index. OpenSearch accepted the writes and kept the unused copy. If `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX` is `true`, the upgrade rebuilds each V2 index that still holds the vectors, once, and removes them. You do not need to change anything, and semantic search is not affected. Plan the upgrade for a quiet period on large deployments. If the setting is `false`, new writes stop adding vectors, and the old ones stay until the index is rebuilt for another reason.

### Search template `clauses` can set `minimum_should_match` ([PR #21665](https://github.com/datahub-project/datahub/pull/21665))

**Affected config:** custom search templates whose `clauses` set `minimum_should_match`, or add a `must` or `filter` to a body whose bool has only `should` clauses. No shipped template has either shape.

**Now:** a `clauses` value for `minimum_should_match` sets the minimum of the bool the clauses merge into and replaces the body's; before, it was ignored. Without one, the body's value stays. A bool with no minimum of its own needs one of its `should` clauses only while it has no `must` or `filter`, so a template that adds one of those to a should-only body should set `"minimum_should_match": 1` in `clauses`; without it, the body's `should` clauses stay optional, as they are today. Templates that do not set the key compose exactly as before.

**Rejected when a template is written:** a `clauses` minimum that is not an integer or a spec string, a `clauses` minimum above the composed query's `should` count (such a query matches no document), a `clauses` minimum while the template's structured-property clauses run, unless it is 1 over a body bool with only `should` clauses and no minimum of its own (otherwise it means one thing where the request has such properties and another where it does not), `clauses` that are not one JSON object or that have keys other than `must`, `must_not`, `filter`, `should` and `minimum_should_match`, and a parent write that would leave an inheriting child breaking either `clauses` minimum rule above. A child is judged on the body, parameters and query fragments it inherits. Write validation now renders every section the way a search does, with the template's `parameters` and its rendered query fragments, so a custom template that sets either can be rejected on its next write for a section that a search renders. No shipped template sets them.

**Upgrade check:** before upgrading, review custom templates whose `clauses` already set `minimum_should_match`. The composed query needs at least as many `should` clauses as that minimum asks for, or its searches return nothing, and an invalid value now fails the search. Beside structured-property clauses, a stored minimum that computes to 0 keeps the wrapper's 1, as before; such a template is rejected on its next write. To list the templates to review, print each one whose `clauses` set the key; a response with a `scrollId` has more pages, read with `&scrollId=<value>`:

```bash
curl -s -H "Authorization: Bearer $DATAHUB_GMS_TOKEN" \
  "$DATAHUB_GMS_URL/openapi/v3/entity/searchtemplate?count=500&aspects=searchTemplateProperties" |
  jq -r '.entities[] | .urn as $u | .searchTemplateProperties.value
    | select(.clauses != null and (.clauses | test("minimum_should_match"))) | $u'
```

After upgrading, `search.template.clauses.unmatchableMinimum` counts searches whose `clauses` minimum is above the `should` count they compose. A later system update that rewrites a shipped template does not apply that template's change when it would newly break an inheriting custom child's `clauses` minimum: the system update logs the rejection, which names the child, and drops that write. The step still completes, so after the child is fixed the template is written only by a later version of the `search-templates` step or a forced run of it.

**Rollback:** a release without this change ignores the key again, and it drops a request's whole `clauses`, `filter` and `must` included, when the request empties the clauses' `should` under a minimum.

### Audit events search requires Get Analytics ([#21734](https://github.com/datahub-project/datahub/pull/21734))

`POST /openapi/v1/events/audit/search` now requires the **Get Analytics** privilege
(`GET_ANALYTICS_PRIVILEGE`) or **Manage System Operations**, the same as
`/openapi/v2/analytics/datahub_usage_events/_search`. **View Analytics**, which all users hold by
default, no longer grants access, and such callers get **403**. Callers that use this endpoint
with a non-admin account or token need a policy that grants Get Analytics.

### Domain and glossary child listings are paged, and totals no longer hide restricted children

The GraphQL `relationships` field for `IsPartOf` (the children of a domain, glossary term group or glossary term) now pages its results and limits the work it does per request, whether or not search access controls are enabled:

- If `count` is omitted, at most 100 children are returned. Before, every child was returned. Set `GRAPHQL_QUERY_DIRECT_CHILD_DEFAULT_COUNT` to change this default.
- `count` is capped at 1000. A larger value is treated as 1000, and a negative `start` or `count` is treated as 0. Set `GRAPHQL_QUERY_DIRECT_CHILD_MAX_COUNT` to change the cap.
- `total` is now the number of children that exist, including any the viewer cannot see. Before, with search access controls enabled, it excluded children the viewer cannot see. A page can therefore hold fewer entries than `count` even when more children follow.
- `count: 0` returns only `total`, with no per-child permission checks.
- Children are returned in URN order, so an offset selects the same children on every request.

If you read these children through the API, request them in pages and keep going while `start + count` is less than `total`. The web UI's glossary delete check only needs `total`, so it now requests `count: 0`.

### Snowflake default `table_types` includes interactive tables ([PR #21476](https://github.com/datahub-project/datahub/pull/21476))

- **(Ingestion / Snowflake)** The Snowflake source now includes `'INTERACTIVE TABLE'` in the default `table_types` set, so interactive tables are discovered and ingested as datasets with subtype `Interactive Table` on a default recipe. Recipes that set `table_types` explicitly are unchanged. **Action:** none required. To keep interactive tables out of ingestion, set `table_types` to a set that omits `'INTERACTIVE TABLE'` (for example `BASE TABLE` and `EXTERNAL TABLE` only).

### Remote executor logs ingestion run output ([#21529](https://github.com/datahub-project/datahub/pull/21529))

The remote executor copies each run's output into its container log (`DATAHUB_EXECUTOR_PRINT_SUBPROCESS_LOGS`, default `true`). To turn it off, set:

- Helm: `global.datahub.executor.ingestions.print_subprocess_logs: false`, through values, not `extraEnvs`.
- Terraform: `executor_ingestions_print_subprocess_logs = false` in `datahub`.
- CloudFormation: `DataHubIngestionsPrintSubprocessLogs=false`.

### Pinned links removed from Settings > Home Page ([#21466](https://github.com/datahub-project/datahub/pull/21466))

If the home page redesign is enabled (`SHOW_HOME_PAGE_REDESIGN=true`, the default), the
**Settings > Home Page** page now manages only announcements. The **Pinned Link** option has been
removed when creating an announcement, and existing pinned link posts no longer appear in the
table. This option had not worked reliably for some time. With the redesign turned off, the page
still offers pinned links.

To pin links on the home page, add a **Quick Link** module (pinned link widget) to your home page
instead. To show pinned links to everyone by default, an admin can edit the **Organization Default
Home** and add Quick Link modules there. Users who haven't customized their home page will see
them automatically.

The upgrade reindexes existing posts in the background so the page can tell announcements from
pinned links. Until that finishes, existing announcements may be missing from the table.

### Stricter permission checks when deleting from the UI or GraphQL

Delete actions in the UI and GraphQL API now check the type of the item being deleted ([PR #21488](https://github.com/datahub-project/datahub/pull/21488)). For example, **Delete Tag** can only delete tags, and **Delete Domain** can only delete domains. Normal use of these actions does not change.

Three cases now require the **Delete Entity** privilege on the item itself:

- Deleting a query that is not attached to any dataset. Before, any signed-in user could delete it.
- Updating a query that is not attached to any dataset, or updating one so that it is no longer attached to any.
- Deleting an assertion that has no definition, for example one left behind by a partial ingestion. Before, any signed-in user could delete it.

If someone sees an "Unauthorized" error when cleaning up these items, give them the **Delete Entity** privilege on those items, or have an admin delete them.

Through the GraphQL API, a query can no longer be created unless it is attached to at least one dataset. The UI always attaches a query to a dataset, so it is not affected.

### `applications` on Metric and SemanticModel in GraphQL ([#21576](https://github.com/datahub-project/datahub/pull/21576))

The `applications` field on the `Metric` and `SemanticModel` GraphQL types now returns the
applications the metric or semantic model belongs to, as it does on other entities. Its type changed
from `EntityRelationshipsResult` to a list of `ApplicationAssociation`. The old field always returned
null, so no data is lost, but a query that selects the old shape, such as
`applications { total relationships { entity { urn } } }`, now fails validation. Select
`applications { application { urn properties { name } } }` instead.

### Semantic search template sends an entity URN to similarity ([#21474](https://github.com/datahub-project/datahub/pull/21474))

System update now writes version 19 of the shipped search templates. `urn:li:searchTemplate:semantic`
routes a query that is an entity URN (lowercase `urn:li:`, an entity type, a colon, and a key) to
`urn:li:searchTemplate:similarity`. A search that names `semantic` in the `searchTemplate` search flag
with an entity URN as the query now returns the entities nearest that entity, as a search that names
`similarity` does, instead of embedding the URN text. The same holds for semantic search
(`semanticSearchAcrossEntities`) when its template surface is on
(`SEARCH_V3_TEMPLATES_ROLLOUT_SEMANTIC_SEARCH=active`), since that surface selects `semantic`. Like that
search, it fails when the entity cannot anchor it, for example when the entity has no stored
embeddings; semantic search reports that as a bad request (`BAD_REQUEST`). In OSS only Document entities have an
embedding profile, so the URN of any other entity type now fails the search, counted as `noAnchor`,
instead of being embedded. The route covers every entity URN on purpose. It reads everything after the
entity type's colon as the key, so a query that starts with a URN and goes on with words, such as
`urn:li:corpuser:jdoe recent dashboards`, is routed too and fails as `noAnchor` instead of being
embedded. Any other query runs on
`semantic` as before. A custom template whose parent is `semantic` inherits the route unless it sets its
own `routes`.

In `searchAcrossEntities`, `aggregateAcrossEntities`, `scrollAcrossEntities`, `browseV2`,
`semanticSearchAcrossEntities`, `semanticSearch`, and `searchDocuments`, an entity can anchor a similarity search, routed
or named, only if that search would show it to the user, except that with view authorization off a
`searchDocuments` anchor is not held to the document READ check its results get. In the first six, a
document that is not published, or not shown in global context, cannot anchor one, whatever entity
types the search asks for, unless the request sets `includeHiddenLifecycleStages`. A user who can
manage documents can still anchor on an unpublished document that has no lifecycle stage. In `searchDocuments`, a document can
anchor one if it is published, or unpublished and owned by the user or one of their groups, or
unpublished and the user can manage documents. A draft cannot, and neither can a document not shown in
global context. Other GraphQL searches, Rest.li, and OpenAPI do not change.

To remove the route on this release, so that a URN query on `semantic` is embedded again, run system
update once with
`DATAHUB_SEARCH_TEMPLATES_REVISION='{"version":"v19-revert","mcps_location":"bootstrap_mcps/search-templates-semantic-revert.yaml","force":true}'`,
then unset the variable. Then check that
`datahub get --urn "urn:li:searchTemplate:semantic" --aspect searchTemplateProperties` shows an empty
`routes` list, since system update only logs a revert the write validator rejects.

### Show Applications setting is hidden by default

Applications are being deprioritized. The **Show Applications** setting on the **Settings > Appearance**
page is now hidden by default ([PR #21432](https://github.com/datahub-project/datahub/pull/21432)),
so admins can no longer turn Applications on from the UI. If your organization already turned
Applications on, they stay visible, and existing Applications are not deleted. To bring the setting
back, set `SHOW_APPLICATIONS_FEATURE_TOGGLE=true` on GMS.

### CLI initialization from scripts

When you run `datahub init` without an interactive terminal, it now stops if an existing
connection points to a different server ([PR #21214](https://github.com/datahub-project/datahub/pull/21214)). This protects your saved connection from being changed
by another script or agent. To connect to another instance, use a separate name, for example
`datahub init --profile acme-staging --host https://acme-staging.example.com/gms --token "<token>"`.
To intentionally replace an existing connection, add `--force`. Refreshing a token for the same
server continues to work. Existing connection files and environment variables keep working.

### Structured property writes follow the policy ([#21453](https://github.com/datahub-project/datahub/pull/21453))

A `privilegeConstraints` list filters the sub-resources an action names. An action that names none
is not filtered by the list. A list of tag URNs matches tag edits and does not match a
structured-property URN, so it does not authorize that property write. A second policy with no list
still grants its privilege in full. A tag or domain on the resource filter still selects which
assets the policy applies to; that is unchanged.

Structured-property and tag writes are allowed by the same privileges as other updates of that
asset: **Edit Entity**, **Manage Documents** on documents, **Edit Entity Properties** for any
property, **Edit Dataset Column Properties** on the parent dataset or the schema field for a
column, **Create Entity** when the asset does not exist yet, and **Delete Entity** when the aspect
is deleted. Rest.li now returns **403** for these authorization failures, as OpenAPI already did.

Answering a form prompt is checked before anything is written. The form must be on the asset and
the answer must set the structured property the prompt asks for. An assigned user or group can
answer that property without **Edit Entity Properties**. The audit stamp stays that user. A user
who is not assigned still needs the property privilege. **Manage Documentation Forms** does not
grant the answer.

### Custom github-documents sources

The shared code of the `github-documents` source moved to `datahub.ingestion.source.repository_documents`, so a GitLab source can reuse it ([PR #21230](https://github.com/datahub-project/datahub/pull/21230)). The documents recipes import are unchanged. Except for the report titles and the `document_mapping` and `hierarchy` settings below, this only affects Python code that subclasses `GitHubDocumentsSource` or imports its modules:

- `_build_document` now takes `repo_path` and `is_directory` instead of `github_path`. A subclass that overrides it must use the new parameters, or it fails with a `TypeError` on the first document.
- `_build_github_external_url` is replaced by `_build_external_url(owner_repo, branch, path, *, is_directory)`. A subclass that overrides the old method, for example to point links at GitHub Enterprise, must override the new one: the old method is no longer called, so links silently fall back to github.com.
- To change how OKF frontmatter is mapped, override the new `_map_okf` method. Patching `map_okf` in `github_documents_source` no longer works, because that module no longer uses it.
- `get_latest_commit_sha` on a repository client now returns `None`, not `"unknown"`, when the branch cannot be resolved. A custom client must do the same.
- The report warnings `github-tree-truncated`, `github-files-truncated` and `github-file-not-read` are now titled `Repository tree truncated`, `Matching files truncated by max_files` and `Repository file not read`. Update any alerting that matches the old titles.
- The `document_mapping` and `hierarchy` settings were never used by this source and are deprecated. A recipe that sets them still runs, with a warning; remove them from the recipe.
- These old import paths still work but are deprecated, and will be removed in a later release. Importing any of them raises a `FutureWarning`. Import from `repository_documents` instead:
  - The `github_documents.okf_*`, `github_hierarchy` and `github_documents_report` modules.
  - In `github_api`: `GitHubFileInfo`, `RepositoryDocumentsClient`, `MAX_FILE_SIZE_BYTES`, `collect_intermediate_directories`, `normalize_document_id`, and the `make_*_source_id` and `resolve_parent_dir_source_id` helpers.
  - In `github_documents_source`: `EXTRACTION_ALGO_VERSION`, `LAST_EXPORTED_CONTENT_HASH_KEY`, `PROP_IMPORT_SOURCE_ID`, `compute_file_content_hash` and `compute_source_hash`.

### Filtering policies with more than one filter group ([#21412](https://github.com/datahub-project/datahub/pull/21412))

The `listPolicies` GraphQL query now treats each entry in `orFilters` as an alternative, the same
way search does: a policy is returned when it matches any one entry. Previously the conditions of
all entries were combined, so a policy had to match every entry. A request with a single entry,
including the Policies page in the UI, returns the same results as before. If a script sends several
entries and expects a policy to match all of them, put those conditions into one entry's `and` list.

### Search templates with a `knn` section that names `model` and `field`

A stored search template whose `knn` section names both `model` and `field`, with no
`retrieval.combine`, is now read as `keywordRerank`. With search template read on, it no longer
runs the earlier document rerank. When hybrid read is on, it reranks the Document rows in the keyword
window with the template's blend, and other rows keep their places. When hybrid read is off, or the
rerank cannot run, the search keeps keyword order instead of failing. The `model` and `field` names
are ignored; the rerank uses the default embedding profile for each entity type. A `knn` section
with only `field` keeps today's behavior. To keep the earlier document rerank, remove `model` from
the section.

### Hard delete removes graph references before the entity

`EntityClient.deleteEntityThenReferences` is renamed to `deleteReferencesThenEntity`
([PR #21481](https://github.com/datahub-project/datahub/pull/21481)). Java code that calls the old
method no longer compiles, and a class that overrode it has to override the new method. The old
override is no longer called.

On GMS, this delete now checks that the delete is allowed, removes the relationships other entities
hold to the deleted one, then deletes it. A delete that is refused leaves those relationships in
place. Deleting the entity first dropped them from the graph, so they stayed on the other entities.

Removing the relationships of an entity that has more than 100 incoming relationships (a tag,
term, domain, user, group or other entity) in one request can time out, so the limit is
`hardDelete.graph-reference-cleanup-limit` (`DATAHUB_HARD_DELETE_GRAPH_REFERENCE_CLEANUP_LIMIT`,
default `100`). `hardDelete.graph-reference-over-limit`
(`DATAHUB_HARD_DELETE_GRAPH_REFERENCE_OVER_LIMIT`) sets what a delete over the limit does. The
default, `SKIP`, deletes the entity without removing those relationships, as before this change: the
entities that pointed at it keep pointers to something that no longer exists. GMS logs a warning
that names the first ten of them and counts `datahub.hard_delete.graph_references_skipped`.
`REFUSE` deletes nothing and returns an error that says how many relationships point at the entity.
A limit of `0` puts every entity that has a referrer over the limit. References that are not graph
relationships are still removed either way. `ReferencesCleanup.choice()` reports which path ran.

To repair the references a skip left behind, [restore the indices](https://docs.datahub.com/docs/how/restore-indices/)
of the entities that pointed at the deleted one, limited with `urnLike` and `aspectNames` to the
aspect that holds the reference, then run `datahub delete references --urn <urn>`. The delete dropped
the graph relationships, and `datahub delete references` finds referrers through the graph, so it
finds nothing until restoring rebuilds them.

If a delete fails because the entity was written to while it was being deleted (with
`featureFlags.reliableHardDelete` on), the relationships to it are already removed and the entity
is only partly deleted. The error says so. Run the delete again to finish it.

The UI and GraphQL use this for hard deletes of applications, assertions, business attributes,
data products, domains, forms, glossary terms and nodes, groups, incidents, ownership types, page
modules, page templates, structured properties, tags, users, and views. OpenAPI, Rest.li, and
`datahub delete` still hard-delete the entity without clearing those relationships first. The Java
client's default does the same, and a remote client uses that default: it deletes the entity, then
hands back the reference cleanup for the caller to run.

### Deleting a Data Product that has children

A Data Product that has child Data Products can no longer be deleted, either hard or soft. Previously
the delete succeeded and the children were left pointing at a parent that no longer existed. The
delete now fails with an error saying the product has children. Delete the children, or move them to
another parent, before deleting the parent. This applies to the UI, GraphQL, OpenAPI,
Rest.li and the `datahub delete` CLI. A bulk delete that removes parents and children together may
reject some parents on the first pass; run it again, or delete the children first. Rolling back an
ingestion run is not affected.

### Rest.li status codes for rejected writes

When a validator rejects a Rest.li request that was previously answered with HTTP 500, such as
deleting an entity, the response is now 422, 403 for authorization failures or 412 for failed
preconditions, matching OpenAPI. Clients that retried these 500s will now get the error straight away.

### OpenAPI status codes for skipped and rejected writes ([#21420](https://github.com/datahub-project/datahub/pull/21420))

A synchronous single-aspect POST to OpenAPI v3 that is skipped by a conditional header, such as
`If-None-Match: *` when the aspect already exists, now returns 204 instead of 404. On OpenAPI v1 and
v2, a proposal that GMS can't accept now returns 400, or 422 if it fails validation (for example, an
unknown aspect), instead of 500. Clients that retried these 500s will now get the error straight away.

### Shipped search templates rerank keyword search and add a semantic template

System update now writes version 17 of the shipped search templates. `urn:li:searchTemplate:fulltext`
sets `retrieval.combine: keywordRerank`, and `urn:li:searchTemplate:light` inherits it. With hybrid
read on (`ELASTICSEARCH_ENTITY_INDEX_V3_HYBRID_READ_ENABLED=true`), keyword search reranks the Document
rows in its ranking window through the template, with the same blend the hybrid reranker used, and
other rows keep their places. With hybrid read off, keyword results do not change. A custom template
whose parent is `fulltext` inherits the rerank, unless it sets its own `knn` that names a `field`:
that `knn` keeps the reading it had before, so one with only `field` is still the earlier document
rerank. The new
`urn:li:searchTemplate:semantic` retrieves by vector. A search uses it when it names it in the
`searchTemplate` search flag. Semantic search (`semanticSearchAcrossEntities`) uses it only behind
its own switch; see "Semantic search can run the semantic search template".
Version 18 adds `urn:li:searchTemplate:similarity` and the `similarity` capability. A search that
names `similarity` in the `searchTemplate` flag, with an entity URN as the query, returns the documents
nearest that entity. Version 18 does not change `semantic`; version 19 adds its URN route. With
version 18 stored, a rollback to a release without similarity needs no extra step, since that release
fails `similarity` only when a search names it.

**Upgrade through the release that adds the semantic search template contract**
([#21359](https://github.com/datahub-project/datahub/pull/21359)) before you upgrade to this one. GMS
pods of an earlier release reject `apiVersion: 2`, so in a rolling upgrade straight from such a release,
keyword search fails on the old pods from the time system update writes these templates until those
pods are replaced.

**Before rolling back** to a release without that contract, restore the previous templates, or keyword
search fails on the new `fulltext`. While this release is still deployed:

1. Change the custom templates the revert would leave invalid. A template whose parent chain reaches
   `fulltext` or `light`, and that sets a `knn` blend without a `field` or sets `profiles` without its
   own `retrieval.combine`, relies on the inherited `keywordRerank`. Remove those sections, or set
   `apiVersion: 2` and `retrieval.combine: keywordRerank` on it so the revert can run. Any custom
   template that declares `apiVersion: 2`, including one changed this way, fails on the earlier release
   when it is selected, so make sure no slot or route selects it there.
2. Run system update once with
   `DATAHUB_SEARCH_TEMPLATES_REVISION='{"version":"v17-revert","mcps_location":"bootstrap_mcps/search-templates-revert.yaml","force":true}'`,
   then unset the variable. `force` runs the revert even if it ran before, for example after a
   re-apply.
3. Check that the revert was written: `datahub get --urn "urn:li:searchTemplate:fulltext" --aspect searchTemplateProperties`
   shows `apiVersion: 1` and no `retrieval`. A revert the write validator rejects is only logged by
   system update, under `mce-consumer batch exceptions` with the template URN, and the step still
   reports success. Then roll back.

The `semantic` and `similarity` templates stay stored, and the earlier release does not use them.

If you later upgrade to this release again, system update keeps the restored templates, because the
version this release writes already ran. To write the shipped templates again, run system update once with
`DATAHUB_SEARCH_TEMPLATES_REVISION='{"force":true}'`, then unset the variable.

### Semantic search can run the semantic search template ([#21473](https://github.com/datahub-project/datahub/pull/21473))

Semantic search (`semanticSearchAcrossEntities`) can now run `urn:li:searchTemplate:semantic` through a
new `semanticSearch` template surface. It is off by default, and nothing changes while it is off. To
turn it on, set `SEARCH_V3_TEMPLATES_ROLLOUT_SEMANTIC_SEARCH=active` on GMS, and
`SEARCH_V3_TEMPLATES_ROLLOUT_SEMANTIC_SEARCH_PERCENT` to serve it to only some users. A blank or missing
setting keeps it off, whatever `SEARCH_V3_TEMPLATES_ROLLOUT` says. The switch takes effect on
Elasticsearch 8.18 or later and OpenSearch 3.5 or later. On older OpenSearch, or when GMS cannot read
the OpenSearch version (reading it needs the `cluster:monitor/main` permission), semantic search stays
on its own kNN search, and GMS logs a warning. GMS reads an unreadable version again at most once a
minute, so granting the permission needs no restart. GMS keeps a version it has read until it restarts,
so after upgrading OpenSearch to 3.5 or later, restart GMS for the switch to take effect. With it on:

- Only documents have an embedding profile in this release, so semantic search through the template
  returns documents only. Other entity types in `ELASTICSEARCH_SEMANTIC_SEARCH_ENTITIES` return
  nothing, and a request for only those types returns an empty page. Keep the switch off if semantic
  search serves other entity types for you.
- Documents follow the same defaults as keyword search: only published documents come back, and only
  those shown in global context unless the filter names `showInGlobalContext`. A request that sets
  `includeHiddenLifecycleStages` gets both kinds. A user who can manage documents also gets
  unpublished documents that have no lifecycle stage.
- As in keyword search, soft-deleted entities and entities in a hidden lifecycle stage are left out
  unless the request sets `includeSoftDeleted` or `includeHiddenLifecycleStages`.
- `ELASTICSEARCH_SEMANTIC_SEARCH_MIN_SIMILARITY`, when set, drops results below that cosine. The
  legacy semantic search applies only the `minScore` search flag.
- Facets come back by default, counted over the results semantic search found, which takes one more
  search engine request per search. Set the `skipAggregates` search flag to skip that request. The
  legacy semantic search returns no facets unless the request asks for structured property facets.
- The query embedding and the vector search share a budget of two seconds, where the legacy semantic
  search sets no timeout. A slow embedding fails as `DEADLINE_EXCEEDED`, and a vector search that
  runs past the budget fails the search, which the keyword fallback below does not cover.
- With the search cache on, results are cached per user and query for the cache's lifetime. The
  legacy semantic search was never cached.
- A query that cannot be embedded fails with an error that names the reason, instead of a generic
  server error: `timeout` as `DEADLINE_EXCEEDED`; `rejected`, `reserveExhausted`, or
  `budgetExhausted` as `SERVICE_UNAVAILABLE`; and `failed` as a server error. Set the new
  `keywordFallbackOnEmbeddingFailure` search flag to get keyword search results instead. The results'
  `keywordFallback` field then names the reason.
- A configuration that would answer with keyword results, such as a `semanticSearch` slot that points at
  a keyword template, fails the search instead.

A new `minSimilarity` search flag sets a raw cosine floor on vector results. It can raise the floor a
template or `ELASTICSEARCH_SEMANTIC_SEARCH_MIN_SIMILARITY` sets, and never lower it. While the switch is
off or does not take effect, semantic search rejects the flag. **Action:** none. Before you turn the
switch on, check that clients expect the document defaults and facet counts above.

### Searches through a vector template report why the query could not be embedded ([#21493](https://github.com/datahub-project/datahub/pull/21493))

Any GraphQL operation whose search runs a vector template, such as a search that names
`urn:li:searchTemplate:semantic` in the `searchTemplate` search flag, now fails with the same errors as
semantic search when the query cannot be embedded, instead of a generic server error:
`DEADLINE_EXCEEDED` (`timeout`), `SERVICE_UNAVAILABLE` (`rejected`), or a server error (`failed`), with
the reason in the message. A Vertex AI or Amazon Bedrock query embedding that is throttled now fails as
`rejected` instead of `failed` or `timeout`, also on semantic search through the semantic search
template: a throttle is not retried, since a retry would outlast the search's budget.
`searchAcrossEntities` and `search` now honor the `keywordFallbackOnEmbeddingFailure` search flag: with
it set, a query that cannot be embedded gets the keyword search results for the same request, without
the named template, and the results' `keywordFallback` field names the reason. A search that names
`urn:li:searchTemplate:similarity` embeds nothing, so it never falls back. **Action:** if a client
retries these searches on a server error, retry on `SERVICE_UNAVAILABLE` and `DEADLINE_EXCEEDED`
instead.

### A similarity search that cannot use its anchor is a bad request ([#21495](https://github.com/datahub-project/datahub/pull/21495))

A similarity search whose query names no entity it can use now fails as a bad request (`BAD_REQUEST`)
on every GraphQL search, as it already did on semantic search, instead of a server error: for example a
search that names `urn:li:searchTemplate:similarity` in the `searchTemplate` search flag, or one that
names `urn:li:searchTemplate:semantic` with an entity URN as the query. **Action:** if a client retries
these searches on a server error, do not retry a bad request.

### Single-entity semantic search can run the semantic search template ([#21495](https://github.com/datahub-project/datahub/pull/21495))

Single-entity semantic search (`semanticSearch`) now follows the same switch as
`semanticSearchAcrossEntities` (`SEARCH_V3_TEMPLATES_ROLLOUT_SEMANTIC_SEARCH`, above). It is off by
default, and nothing changes while it is off: `semanticSearch` keeps its own kNN search and rejects the
`minSimilarity` search flag. With it on, `semanticSearch` runs `urn:li:searchTemplate:semantic` for its
entity type, with every change listed above for `semanticSearchAcrossEntities`. Only documents have an
embedding profile in this release, so `semanticSearch` for any other entity type returns an empty page,
or fails as a bad request (`BAD_REQUEST`) when its query is an entity URN that cannot anchor the
search, such as the URN of an entity that is not a document. An entity URN as the query finds the
entities nearest that entity, which is held to the same rules as on `semanticSearchAcrossEntities`
(see the similarity route entry above): a document that is not published, or not shown in global
context, cannot anchor the search unless the request sets `includeHiddenLifecycleStages`. The keyword
fallback searches the same entity type with the document defaults, so it can return different results
than the single-entity `search`, which adds no document defaults. **Action:** keep
the switch off if clients call `semanticSearch` for entity types other than documents. Before you turn
it on, check that clients of `semanticSearch` expect the document defaults and facets above.

### Search filters on `showInGlobalContext` find documents hidden from global context ([#21490](https://github.com/datahub-project/datahub/pull/21490))

`searchAcrossEntities`, `scrollAcrossEntities`, `aggregateAcrossEntities` and `browseV2` add a
default that hides documents not shown in global context. They also added it to a filter on
`showInGlobalContext`, so a filter for `showInGlobalContext` set to `false` found no documents unless
the request set `includeHiddenLifecycleStages`. Now a filter that names `showInGlobalContext` takes
the place of that default. When the filter has several `orFilters` entries, only those that name the
field lose the default, and a view's filter counts as part of the request's filter. The results are
still published documents only: as before, a filter on `state` or `lifecycleStage` does not change
that, only `includeHiddenLifecycleStages` does, and a user who can manage documents also gets
unpublished documents that have no lifecycle stage. `semanticSearchAcrossEntities` does the same when
it runs the semantic search template. **Action:** none, unless a client filters on
`showInGlobalContext` and expects documents hidden from global context to stay out.

### Vector search templates need OpenSearch 3.5 or later ([#21596](https://github.com/datahub-project/datahub/pull/21596))

On OpenSearch before 3.5, a search that a vector search template serves from the DataHub index now
fails instead of returning an empty page. This covers a search that names
`urn:li:searchTemplate:semantic` or `urn:li:searchTemplate:similarity` in the `searchTemplate`
search flag, an entity URN that `semantic` sends to `similarity`, and a custom template whose ladder
reaches a vector rung. Before 3.5 the OpenSearch k-NN plugin can apply these searches' filter to the
wrong documents, so they could return an empty or incomplete page, depending on the filter; a search
of this kind that returned results before now fails too. The search fails with a server error, GMS
logs a warning once, and the `search.template.vectorRetrieval` metric counts it as `unavailable`. It
fails whatever the template's `onFailure` says, and the `keywordFallbackOnEmbeddingFailure` search
flag does not turn it into keyword results. Keyword search is not affected, including the rerank of
the shipped `fulltext` template (`keywordRerank`), and neither is semantic search
(`semanticSearchAcrossEntities`), which already stays on its own kNN search before 3.5. A template
that an external vector store serves is not affected either. While GMS cannot read the OpenSearch
version, or reads a version of 7 or above, which a cluster in compatibility mode reports whatever it
runs, these searches run as before. **Action:** to use vector templates, upgrade OpenSearch to 3.5
or later, then restart GMS, which keeps the version it has read until it restarts.

### `searchDocuments` through a vector template honors its search flags ([#21596](https://github.com/datahub-project/datahub/pull/21596))

`searchDocuments` with a vector template named in the `searchTemplate` search flag now applies the
`minSimilarity` search flag, which it ignored before, and honors
`keywordFallbackOnEmbeddingFailure`, as `searchAcrossEntities` does: with it set, a query that
cannot be embedded gets the keyword search results for the same request, without the named template.
The `searchDocuments` result does not say that it fell back. A `minSimilarity` outside -1 to 1, or
one on a template whose embedding profile is not cosine, now fails the search as a bad request
instead of being ignored. **Action:** none, unless a client sends such a `minSimilarity`.

### Search template writes reject unknown `retrieval` values ([#21596](https://github.com/datahub-project/datahub/pull/21596))

Writing a search template now fails when `retrieval.total`, `retrieval.facets`, `retrieval.page`, or
`retrieval.authorization` holds a value DataHub does not define, whether the template sets it or
inherits it from a parent. `total` accepts `candidates` and `facets` accepts `candidateUrns`. `page`
and `authorization` have no value yet, so any value there is rejected. No release reads these fields
and the shipped templates set none of them, so search results do not change, and a template that
already stores another value still loads. **Action:** if a custom template sets one of these fields to
another value, remove it before you next write that template or a template that inherits from it.

### Parent Data Product is now checked on every API

Setting a Data Product's parent through OpenAPI, Rest.li or YAML now fails if the parent doesn't exist
or isn't a Data Product, as it already did in the UI and GraphQL ([PR #21307](https://github.com/datahub-project/datahub/pull/21307)).
Create parents before their children. Existing products are unaffected unless their parent is changed.
To turn the check off, set `metadataChangeProposal.validation.dataProductProperties.parent.enabled` to `false`.

### A Data Product's parent can no longer be one of its descendants

Setting a Data Product's parent through OpenAPI, Rest.li, YAML or the Python SDK now fails if the new
parent is one of the product's own descendants, as it already did in the UI and GraphQL. Previously
the write succeeded and left a loop of Data Products with no root. Move the descendant elsewhere
first, in the same request or an earlier one. Existing products are unaffected unless their parent is
changed. The same setting as above turns this check off.

### Glue storage lineage: S3 and Iceberg datasets are no longer owned by the Glue recipe ([#21520](https://github.com/datahub-project/datahub/pull/21520))

With `emit_storage_lineage: true` and `glue_storage_lineage_direction: downstream`, the Glue source writes
the lineage edge on the S3 or Iceberg dataset. Glue's stale-metadata removal no longer records those
datasets, so a changed table Location or path spec cannot soft-delete a dataset that the S3 or Iceberg
recipe owns. Nothing is soft-deleted on upgrade; datasets Glue recorded on earlier runs simply stop
being tracked by it.

Also in this change: an `env` under `target_platform_configs` or `catalog_to_platform_instance` is now
upper-cased like every connector's `env`, and a value outside the known environments fails config
load instead of producing a URN no connector emits. The new `datalake_lineage_config.path_specs`
option only accepts `s3://` path specs.

### Breaking Changes

- [#21570](https://github.com/datahub-project/datahub/pull/21570) **(Ingestion / Qlik Sense)** On Qlik Cloud, a Qlik dataset that only an app's upstream lineage graph names, such as a QVD in a space the API key's user can't see, is now ingested only when the last reloads of the apps that load or store it give exactly one `lib://` path for it. It then gets that path, a browse path and containers under its space, connection and folders; its URN is unchanged. A dataset with no single path, for example a file name read through two connections, is no longer ingested: with stale metadata removal on, the first run after upgrading soft-deletes it, along with any tags, terms, owners or documentation added to it, and the tables that load it link to its URN without a dataset behind it. The run lists these under `graph_named_datasets_without_path`. **Action:** give the API key's user access to the spaces named in the "Qlik spaces the API key can't see" warning so these datasets are listed with their usual URNs, and move anything you attached to the soft-deleted datasets.

- [#21538](https://github.com/datahub-project/datahub/pull/21538) **(Ingestion / Qlik Sense)** On Qlik Sense Enterprise with `read_data_model: true` and stateful ingestion, an app with a `BINARY` statement whose last read ingested BINARY tables, and whose data can't be opened this run, for example because section access now denies it to the service user, counts as partly read, so its last read is kept for up to `max_partial_reads_kept` runs. After that it is ingested without those tables, which stale metadata removal soft-deletes, with a "Qlik BINARY tables are no longer kept" warning. An app whose data was never readable is not affected. **Action:** to keep BINARY tables, give the Engine service user access to these apps' data in section access.

- [#21538](https://github.com/datahub-project/datahub/pull/21538) **(Ingestion / Qlik Sense)** A load script `SELECT` labelled with a variable the connector can't expand in brackets or quotes, such as `[$(vTable)]: SQL SELECT ...`, was ingested as a table literally named `$(vTable)` (`<app id>.$(vtable)`). It is now named like an unlabelled table: after the one data model table with exactly its columns, or `table_<n>`. On-prem, a QVD load with such a label is no longer linked to its QVD, as for an unlabelled load. Other tables keep their names. **Action:** move anything attached to the old `$(...)` datasets onto the new ones, or set the variable in `script_variables` so the table gets its real name.

- [#21531](https://github.com/datahub-project/datahub/pull/21531) **(Ingestion / CSV Enricher)** `filename` can now be an `s3://` path as well as a local path or `http(s)://` URL. Reading from `http(s)://` or `s3://` now needs the plugin's dependencies, which a bare `acryl-datahub` install does not include. A `filename` with any other scheme (for example `gs://`) now fails at config validation. **Action:** if you read the CSV from a URL, install `acryl-datahub[csv-enricher]`.

- [#21472](https://github.com/datahub-project/datahub/pull/21472) **(Ingestion / Informatica)** A run that cannot list all projects, folders, Taskflows or Mapping Tasks now fails instead of finishing with a warning. Stale metadata removal is paused for that run, so objects it did not read are no longer soft-deleted. A folder or Taskflow that fails to process is still a warning, but what it ingested in the previous run is kept instead of soft-deleted. A Taskflow whose definition cannot be exported keeps its `orchestrate` job from the previous run. Datasets that appear only in Informatica lineage are no longer soft-deleted by this source, and a dataset another connector soft-deleted is no longer restored by it.
  **Action:** if runs now fail, fix the permission or API error named in the report. Datasets this source soft-deleted before upgrading stay deleted until the connector that owns them ingests them again.

- **(GMS / Search / Groups)** `corpGroupInfo.email` is now searchable. On Search V2 it is a keyword included in the default query. On Search V3 it is an exact keyword plus `text` and `stemmed` subfields under the `email` label. A group written before this change has no value there until it is written again. **Action:** run RestoreIndices for `corpGroup` so existing groups can be found by email.

- **(GMS / Search / Execution requests)** `requestTimeMs`, the execution request's `requestedAt`, is a date on the execution-request index. It was a `long` holding epoch milliseconds. A live `long` field cannot become `date` in place. **Action:** rebuild that index with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` on the next system update. Epoch-millis values stay valid under the default date format. The stored aspect JSON is unchanged. New writes record schema version 3, and existing rows are not swept.

- [#21223](https://github.com/datahub-project/datahub/pull/21223) **(Data Products / Authorization)** New "Manage All Data Products" platform privilege; creating from the Data Products page now requires it. The privilege lets a user create, edit and delete Data Products in any Domain, including Data Products with no Domain. The create buttons on the Data Products page are now disabled for users without it, instead of failing when the form is submitted. Users who hold Manage Data Products on specific Domains only can still create Data Products from those Domains' Data Products tab. The Root user, Admins and Editors get the privilege by default on upgrade. **Action:** grant Manage All Data Products to any custom role or policy whose users should keep creating Data Products from the Data Products page.

- **(MCP / migrating from `mcp-server-datahub`)** DataHub's MCP tools now ship with DataHub (see Other Notable Changes) and differ from the standalone `mcp-server-datahub`:

  - Write tools are **on by default** (they were off). Each write still runs with the caller's own privileges.
  - New **Ingestion** tools are on by default too: they check recipes and create, run and roll back ingestion sources (with **Manage Metadata Ingestion**).
  - `get_entities` returns a fixed, allowlisted set of fields: the entity's identity and `properties` by default, anything else only when named in `fields`. What it withheld is listed in `omittedFields`.
  - `search_documents` requires `query`.
  - `get_lineage` returns each node's identity and description only; name anything else in `fields` (what it withheld is listed per node in `omittedFields`). To page, pass the response's `nextOffset` back as `offset`.
  - `get_lineage_paths_between` reports "no path found" as `pathCount: 0` with `metadata.noPath`, whose `searchComplete` says whether the search was exhaustive.
  - Tool failures are raised as MCP tool errors (`ToolError`, which clients see as a result with `isError: true`).
  - `enhanced_search` is removed; use `search`.
  - `SAVE_DOCUMENT_RESTRICT_UPDATES` now defaults to `false`: `update_document` may edit any document the caller can edit in DataHub, not only those in the shared folder.

  **Action:** to keep the old behavior, set `TOOLS_IS_MUTATION_ENABLED=false`, `INGESTION_TOOLS_ENABLED=false` and `SAVE_DOCUMENT_RESTRICT_UPDATES=true`, and update agents that relied on the old `get_entities` output, `search_documents` without `query`, or `enhanced_search`. See [Migrating from `mcp-server-datahub`](../features/feature-guides/mcp.md#migrating-from-mcp-server-datahub).

- [#21311](https://github.com/datahub-project/datahub/pull/21311) **(Ingestion / Azure AD)** Users disabled in Azure AD are now ingested as suspended and can't sign in to DataHub. User country now comes from `usageLocation` instead of the mobile phone number. An `azure_ad_response_to_username_attr` that isn't a Graph user property now fails the run. **Action:** before upgrading, check that no one who still needs DataHub access is disabled in Azure AD.

- [#20842](https://github.com/datahub-project/datahub/pull/20842) **(Ingestion / Power BI)** Column-level lineage now follows the same `dataset_type_mapping` filter as table-level lineage, in both `metadata_api_mode` settings. If you narrowed `dataset_type_mapping` to fewer platforms than the default, a Power BI column no longer gets a lineage edge to a column of an upstream table that the mapping excludes; before, the column edge was emitted even though the table edge was not. Duplicate column-level edges, which were emitted once per upstream table of a Power BI table, are also removed. **Action:** none unless you relied on column lineage to platforms you left out of `dataset_type_mapping`; add those platforms to the mapping to keep it. The dropped edges disappear on the next run.
- [#20876](https://github.com/datahub-project/datahub/pull/20876) **(Ingestion / Power BI)** Column-level lineage no longer links a warehouse column to a Power BI _calculated column_ (a column defined by a DAX expression) of the same name, in both `admin_scan` and `workspace_apis` modes; such columns are computed inside the semantic model and the previous edge pointed at a column the warehouse never feeds. For semantic models read through `metadata_api_mode: workspace_apis`, column lineage now follows each column's TMDL `sourceColumn`, so a field renamed in the model points at its real upstream column instead of a same-named one. Native-SQL column lineage likewise drops edges into Power BI columns that are not source columns of the table, such as calculated columns or columns the model removed; they are counted in the report as `cll_dropped_not_a_source_column`. **Action:** none unless you relied on those edges. With the default `incremental_lineage: false` the dropped edges disappear on the next run; with `incremental_lineage: true` they stay, so run once with `incremental_lineage: false` or remove them by hand.

- [#21272](https://github.com/datahub-project/datahub/pull/21272) **(GMS / Semantic search / AWS Bedrock)** When `BEDROCK_EMBEDDING_AWS_REGION` is not set, GMS now calls Bedrock for embeddings in `BEDROCK_AWS_REGION` if that is set, otherwise in `AWS_REGION`, instead of always `us-west-2`. `us-west-2` remains the default when none of the three is set. This only affects deployments that use the `aws-bedrock` embedding provider. Installs that turn on Bedrock through the Helm chart are not affected, because the chart sets `BEDROCK_EMBEDDING_AWS_REGION`. On EKS, IRSA and Pod Identity set `AWS_REGION` to the cluster's region, so a deployment can move even when nobody set the region. A document ingestion recipe that pins `aws_region: us-west-2` in its own Bedrock embedding config can fail the server check with "AWS region mismatch" once the server moves, so update that recipe too. **Action:** if Bedrock must stay in `us-west-2` while `BEDROCK_AWS_REGION` or `AWS_REGION` points elsewhere, set `BEDROCK_EMBEDDING_AWS_REGION=us-west-2`.

- [#21363](https://github.com/datahub-project/datahub/pull/21363) **(Ingestion / Vertex AI)** An `env` under `platform_instance_map` that is not a valid environment (for example `PRDO`) now fails the run at start with `env must be one of ...`. Before, it was accepted and the lineage links to that platform's datasets pointed at an environment that does not exist. Lower-case values such as `prod` are still accepted and give the same dataset URNs as before.
  **Action:** if the run fails at start with this message, correct the `env` of the listed platform to a valid environment such as `PROD` or `DEV`; the error message lists them all.

- [#21239](https://github.com/datahub-project/datahub/pull/21239) **(Ingestion / Vertex AI)** A project listed in `project_ids` (or set in the deprecated `project_id`) that the connector cannot read now fails the run, after the other projects finish. This includes a project with the Vertex AI API turned off, which was a warning before. A project found by discovery (`project_labels` or `project_id_pattern` without `project_ids`) with the API turned off, or with no Vertex AI role, still gives a warning, and its earlier entities are now kept instead of being soft-deleted, except its experiment folders, which can be soft-deleted while the error lasts (warning "Experiment folders not kept while unreadable") and come back on the first run that reads them. An error in the connector itself, rather than one from Google, keeps them too. Entities the connector could not read in a run are kept, and a failed run pauses soft-deletion for every project. A listed project also fails the run when one resource type cannot be read on every run, for example experiments for a service account without ML Metadata permissions; everything else, models included, is still written. A configured region that Google does not list as a Vertex AI location (a typo), or that cannot be checked, now fails the run before any project is read, discovered projects included; regions that Google lists but the installed SDK does not yet support are skipped with a warning.
  **Action:** if a listed project fails, enable the Vertex AI API and grant the service account a Vertex AI role such as `roles/aiplatform.viewer`, or remove the project from `project_ids`. If one resource type fails, grant the permission the report names or set the switch it names, such as `include_experiments: false`. If a configured region fails the run, correct or remove it, or grant `aiplatform.locations.list`. To silence the warning for a discovered project you do not want, grant the role or exclude it with `project_id_pattern`.

- [#21524](https://github.com/datahub-project/datahub/pull/21524) **(Ingestion / Qlik Sense)** `file_connection_to_storage` now also applies to Qlik Sense Enterprise recipes, where it was ignored, and on-prem every entry needs a `storage_uri`, or the run fails at start. QVDs of a mapped storage connection, which were unresolved before, now link to the `abs`, `s3` or `gcs` dataset of their file. Only a folder connection that is also mapped changes identity: its QVDs move from `qlik-sense` datasets to the storage dataset, so with stale metadata removal on, those old `qlik-sense` QVD datasets are soft-deleted, and tags, terms, owners or documentation added to them are not carried over. **Action:** add a `storage_uri` to each on-prem `file_connection_to_storage` entry, or remove the entries. If you map a folder connection, move any metadata from its old QVD datasets to the new ones.

- [#21219](https://github.com/datahub-project/datahub/pull/21219) **(Ingestion / Qlik Sense)** On Qlik Sense Enterprise, QVD datasets are now placed in `Folder` containers that follow their file path (server or share, then each folder), and are browsed under those folders instead of the path split at its dots. Their URNs, schemas and lineage are unchanged. **Action:** update any bookmark or saved browse path that pointed at the old QVD hierarchy.

- [#21186](https://github.com/datahub-project/datahub/pull/21186) **(Ingestion / Qlik Sense)** A few Qlik datasets get new identities or details, so the first run after upgrading soft-deletes their old versions when stale metadata removal is on:

  - Load script tables that have no label in the script were named `<app id>.table_<n>`. When exactly one table of the app's data model has the same columns, they now take that table's name, which changes their URN; otherwise they keep `table_<n>`. Give such loads a label in the script to keep their name stable.
  - QVD datasets now have the `QVD` subtype and are shown without the `.qvd` extension. Their URNs are unchanged.
  - Charts that read no field of the app's tables, such as text objects, no longer list every table of the app as an input.

  **Action:** re-add any tags, terms or descriptions you added in DataHub to unlabelled script tables, as they do not move to the new URNs.

- [#21178](https://github.com/datahub-project/datahub/pull/21178) **(GMS / semantic search)** The `semanticContent` aspect is schema version 3. Each embedding profile can now carry its own state, including whether its vectors are current, a refresh marker, and a content hash. The new fields are optional, so a reader that ignores fields it does not know keeps working, and existing aspects do not need a migration. **Action:** upgrade a client that refuses a `semanticContent` write or read because it requires schema version 1.

- [#21178](https://github.com/datahub-project/datahub/pull/21178) **(GMS / Search V3 semantic search)** Adding an entity type to `ELASTICSEARCH_SEMANTIC_SEARCH_ENTITIES` does not change any index mapping, so vectors already stored for that type are not copied to the V3 index, and a write that resends the same vectors leaves them out. **Action:** after adding a type, run RestoreIndices for the `semanticContent` aspect (`aspectNames=semanticContent`), or run the `semantic-content-index-mismatch` consistency check with its fix applied, so the stored vectors reach the index. System update does not run that check by default, and a check named without a mode only reports what it would fix. The scheduled `datahub-documents` run covers documents only. See [Enabling another entity type](../how-to/semantic-search-configuration.md#enabling-another-entity-type).

- [#21178](https://github.com/datahub-project/datahub/pull/21178) **(Ingestion / datahub-documents)** Incremental mode no longer puts a document's source-version tokens in its content hash. The hash covers the embedded text and processing config. A watched edit that moves a profile's refresh marker re-embeds the document even when its text is unchanged, such as a body edit under a semantic text override. A title-only edit no longer re-embeds it. **Action:** documents checkpointed with source tokens by an earlier build re-embed once when their hash returns to text plus config. Leave incremental mode on to let it happen on the next run.

- [#21178](https://github.com/datahub-project/datahub/pull/21178) **(Ingestion / datahub-documents)** The built-in `datahub-documents` source now runs only when `DATAHUB_DOCUMENTS_BOOTSTRAP_VALUES` sets `"enabled": true`. Values without `enabled` write a schedule that never fires, so new and updated documents stop getting vectors for semantic search, and the system update still reports success. The standard `datahub-upgrade` image already sets `{"enabled": true}`. **Action:** if you set `DATAHUB_DOCUMENTS_BOOTSTRAP_VALUES` yourself (for example to pin `ingestion.version` or change the schedule), include `"enabled": true`. On Helm, use chart version 1.1.12 or later, which sets `enabled: true` in `datahubSystemUpdate.bootstrapMCPs.datahubDocuments.values`. Charts 0.9.1 to 1.1.11 do not, so add `enabled: true` to those values before you upgrade, or upgrade the chart first. Set `"enabled": false` to stop the source on purpose. See [End-to-End: Push, Index, and Verify](../api/tutorials/documents.md#end-to-end-push-index-and-verify).

- [#21178](https://github.com/datahub-project/datahub/pull/21178) **(GMS)** An aspect's creation time and creator (`systemMetadata.aspectCreated`) are now set only by the server. The first write of an aspect records them, including writes made by the system user, and later writes keep them. A value sent with a write, for example through the OpenAPI `systemMetadata` field, is ignored. **Action:** stop sending `aspectCreated` if you relied on setting it; read it back from the stored aspect instead.

- [#21178](https://github.com/datahub-project/datahub/pull/21178) **(GMS / semantic search)** A write whose search index update runs in the request (a UI write with UI hooks enabled, or a write carrying the `X-DataHub-Sync-Index-Update` header) now also writes the `semanticContent` refresh marker it causes in the request, instead of queueing it. The request takes slightly longer, and it fails if the marker write fails, even though the source aspect is already saved. **Action:** none.

- [#21159](https://github.com/datahub-project/datahub/pull/21159) **(Ingestion / GitHub documents)** OKF import is now off by default. The default-on behavior only shipped in 1.7.0.20 release candidates. Files, including their frontmatter, are imported as plain text unless you opt in. Server support is no longer detected automatically. **Action:** set `enable_okf: true` to import OKF concepts; this requires a DataHub server with the `okfProperties` aspect and fails the run if the server does not support it. Turning OKF off clears previously imported OKF metadata when a graph connection is available.

- [#21095](https://github.com/datahub-project/datahub/pull/21095) **(GMS / Search)** The opt-in setting `ELASTICSEARCH_SEARCH_HIDE_NON_PRIMARY_SIBLINGS` is removed. It was never in an OSS release, but some builds had it. With it on, a search could leave out a whole sibling group, and API, SDK and CLI listings could skip datasets. Search, autocomplete and browse no longer hide non-primary siblings. **Action:** remove the variable if you set it; it is ignored.

- [#20369](https://github.com/datahub-project/datahub/pull/20369) **(Ingestion / Qlik Sense)** Upstream lineage of Qlik Cloud app tables now uses the database and schema Qlik reports for each table before the `database` and `default_schema` set in `data_connection_to_platform_instance`, uses the recipe's `env` when the mapping sets none, and leaves out upstream tables whose database or schema is still unknown on platforms that need them (SQL Server, Snowflake, PostgreSQL, Redshift, Databricks and BigQuery need database and schema; MySQL, MariaDB and Oracle need two parts). Some upstream URNs change and lineage to unqualified tables is removed. An app that is only partly read now fails the run, so stale metadata removal is skipped for that run instead of soft-deleting what was not read. A Qlik Cloud app whose load script is denied by permissions is not partly read: it is ingested from its data model and the run reports a warning. **Action:** set `database` and `default_schema` for connections whose tables lose upstream lineage.

- [#21077](https://github.com/datahub-project/datahub/pull/21077) **(Ingestion / Qlik Sense)** Tables in a Qlik app's data model, and tables read from an app's load script, now have the subtype `Qlik Table` instead of `Qlik Dataset`. Qlik Cloud catalog datasets, the data files stored in a space, keep `Qlik Dataset`. URNs, schemas and lineage are unchanged. **Action:** after the next Qlik Sense run, update any saved search, view or filter that uses the `Qlik Dataset` subtype to find app tables.

- [#19432](https://github.com/datahub-project/datahub/pull/19432) **(Ingestion / Kafka Connect)** A `generic_connectors` entry for a source connector now takes precedence over DataHub's built-in handling of that connector class, as it already did for sink connectors. Before, an entry naming a JDBC, Snowflake, Debezium or MongoDB source connector was ignored. Entries that only describe sink lineage (`target_dataset` / `target_platform`) still do not apply to source connectors. **Action:** remove `generic_connectors` entries for source connectors you want DataHub to handle itself.

- [#20369](https://github.com/datahub-project/datahub/pull/20369) **(Ingestion / Qlik Sense)** Upstream lineage of Qlik Cloud app tables now uses the database and schema Qlik reports for each table before the `database` and `default_schema` set in `data_connection_to_platform_instance`, uses the recipe's `env` when the mapping sets none, and leaves out upstream tables whose database or schema is still unknown on platforms that need them (SQL Server, Snowflake, PostgreSQL, Redshift, Databricks and BigQuery need database and schema; MySQL, MariaDB and Oracle need two parts). Some upstream URNs change and lineage to unqualified tables is removed. An app that is only partly read now fails the run, so stale metadata removal is skipped for that run instead of soft-deleting what was not read. The exception is an app whose last read was recorded by stateful ingestion with stale metadata removal ([#21060](https://github.com/datahub-project/datahub/pull/21060)): it keeps its previous entities and is reported as a warning, not a failure, so stale removal still runs. Other partly read apps still fail the run. Per-app state is now kept for every run with stateful ingestion and stale metadata removal, on Qlik Cloud too, and holds every entity URN a second time, so large Qlik Cloud tenants may need to raise `stateful_ingestion.max_checkpoint_state_size`. A Qlik Cloud app whose load script is denied by permissions is not partly read: it is ingested from its data model and the run reports a warning. **Action:** set `database` and `default_schema` for connections whose tables lose upstream lineage.

- [#20849](https://github.com/datahub-project/datahub/pull/20849) **(Ingestion / Dremio)** `schema_pattern` is now matched from the start of each schema path, on every Dremio edition, as `AllowDenyPattern` does. Before, Dremio matched it anywhere in the path. An allow pattern such as `sales` no longer matches `my_source.sales`, and a deny pattern such as `temp` no longer excludes `prod.temp_x`. Patterns that use `\d`, `\w`, `\s` or `\b` now match what they say; they matched the opposite before. **Action:** to match anywhere in the path, start the pattern with `.*`, for example `.*sales`. Patterns that start with `^` and have no top-level `|` behave as before, apart from the escapes. With stateful ingestion and `remove_stale_metadata`, datasets that no longer match are soft-deleted on the next run.

- [#21114](https://github.com/datahub-project/datahub/pull/21114) **(Ingestion / Dremio)** On Dremio Enterprise and Dremio Cloud, `schema_pattern` is now matched against each dataset's schema path (`my_source.my_schema`) instead of its full path, as on Community Edition. Patterns ending at the schema, such as `^my_source(\.my_schema)?$`, now match the datasets in it, and deny patterns ending at the schema now exclude them. **Action:** (1) a pattern ending in `\..*`, such as `^my_source\.my_schema\..*`, no longer matches datasets directly in `my_schema`: as an allow pattern they are no longer ingested, as a deny pattern they are now ingested. Write it as `^my_source\.my_schema($|\..*)`. (2) A pattern that matches dataset names, such as deny `.*_vw$`, no longer filters datasets; move it to `dataset_pattern`. Patterns ending in `($|\..*)` behave as before. With stateful ingestion and `remove_stale_metadata`, datasets that no longer match are soft-deleted on the next run, and the ingestion report doesn't list them, so check your patterns before upgrading.

- [#21172](https://github.com/datahub-project/datahub/pull/21172) **(Ingestion / Unity Catalog)** Recipes that don't set `schema_pattern` no longer ingest each catalog's `information_schema` schema and its system views. The automatic `information_schema` deny was meant to apply to every recipe but only took effect when `schema_pattern` was set explicitly. That deny now matches the schema name exactly: schemas whose names merely start with `information_schema`, such as `information_schema_archive`, were dropped from recipes that set `schema_pattern` and are now ingested. **Action:** none for most users. With stateful ingestion and `remove_stale_metadata`, datasets already ingested from `<catalog>.information_schema` are soft-deleted on the next run.

- [#21138](https://github.com/datahub-project/datahub/pull/21138) **(GMS / Cassandra)** Entries in `CASSANDRA_HOSTS` (`cassandra.hosts`) and `CASSANDRA_READ_POOL_HOSTS` are now trimmed, and blank entries are skipped, so `host1, host2` works. A Cassandra-backed GMS whose `CASSANDRA_HOSTS` is empty or has only blank entries now fails at startup. Before, it quietly connected to `localhost`. **Action:** if you relied on that, set `CASSANDRA_HOSTS=localhost`.

- [#21097](https://github.com/datahub-project/datahub/pull/21097) **(Ingestion / meta mapping)** When a `meta_mapping` or `column_meta_mapping` rule (dbt, Kafka, Confluent Schema Registry, Cube) with `add_tag`, `add_term` or `add_terms` matches a list value, each matching list item now produces its own tag or term. Before, the matching items were joined with commas into a single tag or term, for example one tag `PII,Sensitive` instead of `PII` and `Sensitive`. As before, a matching item is used whole, even when the pattern only matches its prefix. The `add_terms` `separator` now splits each item on its own instead of the comma-joined string. `add_owner` already produced one owner per item and is unchanged. **Action:** none for most users. The next run replaces the combined tags and terms with one per item; if you referenced the combined tag or term anywhere (policies, searches, glossary), switch to the per-item ones.

- [#20983](https://github.com/datahub-project/datahub/pull/20983) **(GMS / Search V3)** Search V3 starts when primary storage is Cassandra (`entityService.impl=cassandra`) and `ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED=true`, which is the default. Existing rows are not copied. Cassandra does not stream stored aspects, so the fill that would copy them cannot run, and only later writes reach the V3 index. When V2 indices already exist, startup keeps serving and writing V2, because that fill cannot be stamped complete on Cassandra. When they do not, search reads V3. **Action:** on Cassandra, stay on V2 by setting `ELASTICSEARCH_ENTITY_INDEX_V2_ENABLED=true` and keep ZDU off. Leaving V3 off while V2 stays at its new default leaves both families off. Re-ingesting copies only what ingestion sources emit. Policies, users, groups, views, and other entities created in the UI or API, and not written again after Search V3 came on, never reach V3, and on Cassandra nothing else copies them. Policies load from the search index, so a custom policy that was not written again stops applying after reads move to V3. The startup hold never sees a complete mark on Cassandra, so reads stay on V2 while any V2 index exists. To move reads, check that V3 holds the metadata you need, including those policies, set `ELASTICSEARCH_ENTITY_INDEX_V2_ENABLED` back to false, then remove the V2 indices and restart. With that flag still on, system update rebuilds the V2 indices and the next start holds reads on V2 again. Those rebuilt indices only have the writes since the rebuild. See the [#21030](https://github.com/datahub-project/datahub/pull/21030) entry for the full Search V3 change.

- [#20957](https://github.com/datahub-project/datahub/pull/20957) **(Ingestion)** Recipes for the `datahub`, `datahub-documents`, `feast`, `file`, `okta`, `redash` and `slack` sources now fail if they contain a config key the source does not recognise, as nearly every other source already does. Before, unknown keys (for example a misspelled option) were silently ignored. In non-debug mode, their config errors no longer echo the recipe's values, and their secrets are masked in logs. **Action:** remove or correct any unknown keys in these recipes.

- [#20825](https://github.com/datahub-project/datahub/pull/20825) **(Ingestion / Airflow plugin)** The DataHub hooks and `DatahubEmitterOperator` convert a `MetadataChangeEvent` you pass them into one `MetadataChangeProposalWrapper` per aspect before emitting, so no MCE leaves the plugin. The REST hook writes each aspect in its own request, the same path MCPs passed to it already take, so a failure partway through can leave some of the entity's aspects written. Those requests follow the `DATAHUB_EMIT_MODE` environment variable (default `SYNC_PRIMARY`); under an async mode, an aspect GMS rejects after accepting the write no longer fails the task. The Kafka hook writes to `MetadataChangeProposal_v1` instead of `MetadataChangeEvent_v4`. The file hook writes one record per aspect. **Action:** if you turned off the MCE consumer or read `MetadataChangeEvent_v4` yourself, read `MetadataChangeProposal_v1` instead. If your Kafka connection sets the legacy `topic` extra, set `topic_routes` instead, since `topic` renames only the MCE topic.

- [#20851](https://github.com/datahub-project/datahub/pull/20851) **(Authorization / Data products)** Creating a data product with only **Manage Data Products** on the target domain works again, and the checks around it change in three ways. Naming a data product that does not exist yet is no longer checked as a rename, so a REST/OpenAPI principal with **Create Entity** alone can now create a named data product; previously that write also needed **Edit Entity** on the product or **Manage Data Products** on a domain proposed in the same batch. **Manage Data Products** on every proposed domain (or **Edit Entity** on those domains) now also authorizes giving a data product its first `domains`, which is the write `createDataProduct` performs; moving or clearing the domains of a product that already has some still requires **Edit Entity** or **Edit Domain** on the product. A `domains` aspect that lists its domains only in `domainAssociations` now counts as domain membership for every entity type, so a domain-scoped writer moving such an entity must be allowed in its current domain as well as the proposed one, and otherwise gets a 403; previously only the proposed domain was checked. The `createDataProduct` mutation also rejects a `domainUrn` that is not a domain before writing anything. **Action:** none for UI users. Grant **Edit Entity** in the current domain to domain-scoped automation that moves association-backed entities between domains.

- [#20998](https://github.com/datahub-project/datahub/pull/20998) **(Ingestion / dbt)** dbt exposures, ingested as dashboards, no longer record the ingestion time as the dashboard's created or last-modified time. dbt has no per-exposure created or modified time, and stamping every run with the wall clock made an unchanged exposure look modified. After the next dbt run, `dashboardInfo.lastModified` is the schema default (time 0, actor `urn:li:corpuser:unknown`) instead of the run time and `urn:li:corpuser:dbt_ingestion`. The dashboard page hides a last-modified time of 0, so those dashboards no longer show a "changed" time. Search on `createdAt` and `lastModifiedAt` (Search V3: `sourceCreatedAt` and `sourceLastModifiedAt`) sees epoch 0. The first run after upgrading writes one new `dashboardInfo` version; later unchanged runs do not. Title, description, URL, custom properties, and upstream datasets are unchanged. **Action:** none, unless you sort, filter, or alert on an exposure dashboard's created or last-modified time, or on the `dbt_ingestion` actor. Those read the unknown default after the next run.

- [#21007](https://github.com/datahub-project/datahub/pull/21007) **(GraphQL)** Removed three operations that were declared in the schema but never implemented, so they always returned `null` and changed nothing: `Mutation.deleteERModelRelationship`, `Mutation.updateApplication` (and its `UpdateApplicationInput` input type) and `Query.listApplicationAssets`. Separately, `relationships` now returns results on the entity types that answered `null` for it (for example `DataPlatform`, `DataHubPolicy`, `Form`, `Post` and `StructuredPropertyEntity`), as do `Assertion.lineage`, `ERModelRelationship.lineage`, `DataHubRole.aspects` and `SchemaFieldEntity.relatedDocuments`. **Action:** remove any of the three operations from client queries; a query that still names one now fails validation. To delete an ER model relationship use `datahub delete --urn`; to change an application's description use `updateDescription`; to list an application's assets use `searchAcrossEntities` with an `applications` filter on the application urn.

- [#20955](https://github.com/datahub-project/datahub/pull/20955) **(DataHub Lite)** Free-text search now matches only current values, so a renamed entity no longer matches its old name. Use `get_aspect()` or `list_versions()` to read historical values. If you maintain a custom Lite backend, implement the new `get_aspect()`, `list_versions()`, and `transaction()` methods, update `search()` to match current values only, and update `write()` to accept `if_version_match` and return aspect version numbers. Failed aspect or edge writes now raise and roll back the complete record; handle the error before retrying. Existing SQLite and DuckDB database files need no migration. See [Versioned aspects and transactions](../datahub_lite.md#versioned-aspects-and-transactions).

- [#21030](https://github.com/datahub-project/datahub/pull/21030) **(GMS / Search)** New installs that leave the search index switches unset write and read Search V3 only. An upgrade that already has Search V2 entity indices keeps serving and writing V2 until each paired V3 index is marked complete, then restarts GMS and both consumers together; see [Moving search to V3](../how/upgrading-datahub.md#moving-search-to-v3). Semantic search reads the same index family as keyword search, so with these defaults it reads the V3 document embeddings. Documents embedded before V3 writes were on have no V3 vectors until they are re-indexed or re-embedded. To keep keyword and semantic reads on V2, set `ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED=false` with V2 on. Semantic search on V3 uses the same engine floor as V2 semantic search: OpenSearch 2.17+ (2.19+ for faiss cosine) or Elasticsearch 8.18+. Fresh installs no longer create or query Search V2 entity indices. Keyword search and scroll use the shared Search V3 templates. Browse text uses the search router, and lineage search uses the same seeds as entity search. Once reads move to V3, the legacy `browse` and `browsePaths` API returns no entities, so clients must move to `browseV2`, which the UI already uses. During the startup hold, that legacy API still returns entities. Browse V2 has been the default browse experience since v0.11.0, when `SHOW_BROWSE_V2` defaulted on ([#8737](https://github.com/datahub-project/datahub/pull/8737)); v0.10.5 shipped it off. Existing V2 indices stay on the cluster, and search keeps serving them until the paired V3 index is marked complete. Cassandra is not a supported upgrade path. It was never validated for zero-downtime upgrade: the ZDU tests run on MySQL, and the schema-version sweep finds no Cassandra rows and finishes without an error. Supporting Cassandra for upgrades after v1.6.0 is still a todo. `streamAspectBatches` returns no rows, so with incremental reindex on, system update fails before creating the V3 indices, and RestoreIndices and the MCL/MCP steps copy nothing. The quickstart-cassandra profile sets `ZDU_STAGE_20=false`. With incremental reindex off, system update creates empty V3 indices and later writes fill them. Existing Cassandra metadata is not copied. **Action:** on Ebean with existing V2 indices, keep incremental reindex on (`ZDU_STAGE_20=true`) so system update builds and fills the V3 indices, then restart GMS, the MAE consumer, and the MCE consumer together once catch-up has marked them complete. On Cassandra, stay on Search V2 or re-ingest after the upgrade, and do not enable ZDU. An install that already had V3 keyword read on and V2 off must set `ELASTICSEARCH_ENTITY_INDEX_V3_CUTOVER_ACKNOWLEDGED=true` for the upgrade, or stamp `_meta.v3Cutover` to `retired` on the V2 indices (or delete them) before upgrading. Otherwise startup serves the stale V2 copy, including policies created after V2 was turned off, and on Cassandra that does not clear. The flag is a one-start statement and must not be derived from a chart's search mode. Later starts trust the retired stamp even if the flag stays set. It does not skip a first migration: it stamps V2 retired when every paired V3 index exists, is not marked incomplete, and at least one holds a document of its entity type. A type whose V2 index has no documents is unused, so an empty V3 count for it does not block the cutover. A V3 count below the V2 count still qualifies when that type has at least one V3 document. A type whose V2 index has documents and whose V3 index has none stays on V2 while every pair is in that state. When some V3 index has documents of its entity type and another is missing, incomplete, empty of a type its V2 index still holds, or cannot be counted, GMS and the consumers stop instead of serving V2. After the cutover, a missing V3 alias, or one whose listing or mapping cannot be read, stops GMS and the consumers. An index marked `incomplete` does not: readers serve whatever the alias points at. A rebuild keeps that alias on the previous backing index until the fill swaps it. A lost index, or one `RestoreIndices -a clean` deletes and recreates, is empty under the name readers use. That empty index is the same state a lost index or a restore already produces today. Once V3 is the read path the V2 indices are retired, so there is not necessarily a V2 index left to read, and nothing switches reads back to V2. Helm `v2`, `migrate`, and `v3` before that restart still read V2, so this window does not apply there. With incremental reindex on, the non-blocking fill copies rows from primary storage and catch-up marks the index `complete`. With it off, the recreated index stays empty until `RestoreIndices` has run and the MAE consumer has indexed the events it emits. While the policy index exists and has no documents, the next policy refresh replaces the cache: the system actor is still allowed, each user can still view their own page, and every other request is denied. A partial index grants only the policies already written. A refresh that cannot scroll leaves the previous cache in place. To keep the previous behavior, set `ELASTICSEARCH_ENTITY_INDEX_V2_ENABLED=true`, `ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED=false`, `ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED=false`, and `SEARCH_V3_TEMPLATES_ENABLED=false`, then restart GMS, the consumers, and system update.

- [#21030](https://github.com/datahub-project/datahub/pull/21030) **(Quickstart / OpenSearch 3)** `datahub docker quickstart --version head` or `--version quickstart`, and the unversioned Docker Compose profiles that use the default OpenSearch service (`quickstart*` and `debug*`, excluding `debug-elasticsearch`, `quickstart-opensearch2`, `debug-opensearch2`, `quickstart-opensearch3`, and `debug-opensearch3`) now run OpenSearch 3.7 and keep search data in a new `os3data` volume, with schema-field document-id hashing on. OpenSearch 2.x data cannot be read by 3.x. `datahub docker quickstart` with no `--version` keeps the v1.9.0 compose, which runs OpenSearch 2.19.3 on `osdata`, so existing 2.x data stays readable there. OpenSearch 3 becomes the no-version default in a later release. **Action:** none for most users. The CLI keeps an install on OpenSearch 2.x only for `head` and `quickstart`, and only when a DataHub search container is still on an OpenSearch 2 image and `datahub_os3data` is not confirmed to contain a `nodes` directory, or when `datahub_osdata` contains a `nodes` directory and `datahub_os3data` is confirmed missing or has no `nodes` directory. A failed volume listing does not count as empty and does not pin, unless a DataHub search container is already on an OpenSearch 2 image, in which case the pin stays. The pin also requires `DATAHUB_SEARCH_TAG`, `DATAHUB_SEARCH_VOLUME`, and `ELASTICSEARCH_INDEX_DOC_IDS_SCHEMA_FIELD_HASH_ID_ENABLED` to be unset. A pinned `--version` such as `v1.7.0` keeps its own compose file and does not get this pin. It then prints the steps to move to 3.x (back up, `datahub docker nuke`, start quickstart, restore). Docker Compose users who start an unversioned profile directly get an empty search index when `datahub_os3data` is absent or empty; an existing `datahub_os3data` volume is reused. To stay on 2.x, use the `quickstart-opensearch2` / `debug-opensearch2` profiles (`./gradlew quickstartOS2` / `quickstartOS2Debug`), or set `DATAHUB_SEARCH_TAG=2.19.3`, `DATAHUB_SEARCH_VOLUME=osdata`, and `ELASTICSEARCH_INDEX_DOC_IDS_SCHEMA_FIELD_HASH_ID_ENABLED=false`.

- [#20935](https://github.com/datahub-project/datahub/pull/20935) **(Ingestion SDK / Custom embedding providers)** Custom embedding integrations must now specify whether text is a document or a search query. **Action:** update calls to `EmbeddingProvider.embed` to pass `task=EmbeddingTask.DOCUMENT` or `task=EmbeddingTask.QUERY`. If you maintain a custom provider, update its `embed` method to accept the required keyword-only `task` argument and handle the appropriate task. Separately, a `datahub-documents` recipe that sets a custom `embedding.model_embedding_key` (one that differs from the model's default key) re-embeds every document once on its first incremental run after upgrading, because the key is now part of the change check; recipes using the default key are unaffected.

- [#20962](https://github.com/datahub-project/datahub/pull/20962) **(Ingestion / Kafka emitter, Airflow)** `DatahubKafkaEmitter`, and therefore the Airflow `DatahubKafkaHook`, no longer writes to the MCE topic. Each `MetadataChangeEvent` is published as one MCP per aspect to the MCP topic. The `MetadataChangeEvent` entry in `topic_routes` is ignored, and the legacy `topic` field is removed. **Action:** if you consume the MCE topic directly, read the MCP topic instead; drop `topic` and any `MetadataChangeEvent` route from your Kafka emitter, `datahub-kafka` sink recipe, or Airflow Kafka connection config.

- [#20915](https://github.com/datahub-project/datahub/pull/20915) **(Ingestion / Dremio)** More `source_mappings` upstream URNs now match the URNs the target connector ingests: object storage (S3 and others) keeps the root path's case and no longer starts with `/` (`/my_bucket/key` is now `my_bucket/key`); Oracle and SAP HANA names are normalized like their SQLAlchemy dialects (ALL-UPPERCASE names lowercased, reserved words and names needing quotes kept); Db2 upstreams use the uppercased database; and Dremio-to-Dremio upstreams are named `dremio.<path>`, lowercased, like the Dremio source names its datasets. The report lists one sample upstream URN per mapped source in `source_mapping_sample_upstream_urns`. The missing-`platform_instance` warning now fires only for sources listed in `source_mappings`, a source whose type has no built-in category gets a warning suggesting `source_type_mappings`, and a `source_mappings` entry that matches no ingested source (for example because `schema_pattern` filters out the source itself) gets a warning. **Action:** with `incremental_lineage: false` (the default) the next run replaces each table's COPY upstream. With `incremental_lineage: true` the old upstream edge stays: run once with `incremental_lineage: false`, or remove the stale edge.

- [#20910](https://github.com/datahub-project/datahub/pull/20910) **(Ingestion / Dremio)** The upstream URN that `source_mappings` emits for a table in a SQL Server, MySQL, Snowflake or Teradata source no longer repeats the database. These Dremio sources list databases as folders, so the path already starts with the database, and the database from the Dremio source config was prepended a second time (`my_db.MY_DB.dbo.my_Table` is now `MY_DB.dbo.my_Table`). Postgres, Redshift, Synapse and other sources that list only schemas still get the configured database prepended, now in the case it is configured instead of lowercased. Snowflake upstream names are now lowercased, and Oracle UPPERCASE schema and table names are lowercased, matching the URNs the Snowflake and Oracle connectors produce by default. `source_type_mappings` entries accept `database_in_path` to declare the path shape of a custom source type. **Action:** with `incremental_lineage: false` (the default) the next run replaces each table's COPY upstream. With `incremental_lineage: true` the old, wrong upstream edge stays next to the new one: run once with `incremental_lineage: false`, or remove the stale edge. If the target connector was run with non-default casing, set the new per-mapping `convert_urns_to_lowercase` option: `true` for a SQL Server source ingested with `convert_urns_to_lowercase: true`, `false` for a Snowflake source ingested with `convert_urns_to_lowercase: false`.

- [#20777](https://github.com/datahub-project/datahub/pull/20777) **(Ingestion / Kafka profiling)** Topic profiles now describe the message data more accurately, so their contents change on the first run after upgrading. Lists nested inside JSON or Avro objects are profiled as fields instead of being skipped. Messages that have no registered schema are decoded as text or JSON instead of profiled as raw bytes. A message whose value cannot be decoded, or whose key cannot be decoded while its value is null, no longer counts toward the profile, so row counts can drop on topics carrying binary payloads; a decodable value with an undecodable key is still sampled, without the key. Field paths that contain a version marker such as `[version=2.0]` are no longer split at the dot. **Action:** none. The next profiling run replaces each topic's stored profile, except on a topic where no sampled message can be decoded: no new profile is emitted for it, so its earlier profile stays. Any monitor or comparison that reads profile row counts or field lists may see a one-time change.

- **(System update / Elasticsearch reindex)** With `ELASTICSEARCH_BUILD_INDICES_ALLOW_DOC_COUNT_MISMATCH=true` and `ELASTICSEARCH_BUILD_INDICES_CLONE_INDICES=true` (clone indices already default to true), the legacy reindex poll finishes when the destination has reached the source document count sampled once at the start of polling and the Elasticsearch `_reindex` task has finished or its record is gone. It no longer waits for the live source count, which keeps moving while GMS is writing. If that bar is not met, the upgrade fails and does not swap the alias. Previously a mismatch after the poll gave up was logged and the alias was swapped anyway. The default remains `false`, so upgrades that do not set the flag are unchanged. **Action:** if you set the flag so a short reindex would still promote the new index, stop writes before the upgrade or leave the flag off and use the incremental reindex path. A miss now fails the system update instead of swapping.

- [#16336](https://github.com/datahub-project/datahub/pull/16336) **(GraphQL / REST / OpenAPI / Validation)** Aspect-validator rejections now carry the validator's own message. GraphQL returns 400 BAD_REQUEST (403 UNAUTHORIZED for authorization failures) with an `errorSource: "VALIDATION"` extension, instead of a 500 whose message buried the validator text in a Java object dump. REST and OpenAPI error messages change from `Failed to validate MCP due to: ValidationExceptionCollection{...}` to the validator text. **Action:** clients that match on the old status codes or message text should switch to the new codes, the message text and, for GraphQL, the `errorSource` extension.

- **(GMS / Search V3 has-value fields)** Search V3 indexes a `has*` boolean only for a field with a `searchLabel`, such as `hasDescription`, `hasOwners`, `hasTags`, and `hasDomain`. A regular field no longer gets one: `hasRowCount`, `hasColumnCount`, `hasSizeInBytes`, `hasActiveIncidents`, and the other booleans declared without a label are not mapped. The lineage presence booleans `hasUpstreams`, `hasFineGrainedUpstreams`, `hasDatasetUpstreams`, `hasFieldUpstreams`, and `hasUpstreamMetrics` keep their boolean because their fields declare a `searchLabel`. Presence is `EXISTS` or `IS_NULL` on the field itself. A dedicated URN root stores that value on `<field>_urn`, so active incidents are `activeIncidents_urn`. A row count of `0` still counts as present and an empty value does not. A filter that still names a removed boolean is corrected when it is a presence check: true or `EXISTS` becomes `exists` on that field, and false or `IS_NULL` matches documents where it is missing. A contains, range, or other condition is not a boolean check and matches nothing. A sort on that boolean sorts the field instead. Search V2 and V2.5 still index every `hasValuesFieldName`. Shipped ranking templates use `exists` on `rowCount`, `columnCount`, and `activeIncidents_urn`. **Action:** none if Search V3 write was never turned on. Otherwise rebuild the V3 indexes with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` on the next system update. See [Search and Graph Reindexing](./restore-indices.md).

- **(GMS / Search V3 keyword fields)** Search V3 indexes (`*index_v3`) no longer map a `.keyword` subfield. A keyword root field such as `name`, `platform`, or `lifecycleStage` now stores the value as written, with no lowercasing or accent folding, and is the field that filters, facets, sorts, and exact matches read. A `string` or `rich_text` structured property also drops `.keyword` on Search V3. Search V2 is unchanged. This roughly halves the number of mapped root fields, which keeps V3 indexes further from the field limit. This GMS still accepts a filter, facet, sort, or search template that names `<field>.keyword` and reads the root field. A plain exact match in the full-text query still ignores case. An exact keyword filter matches the stored casing. A contains, starts-with, or ends-with filter, and an unquoted fielded value such as `/q name:Orders*`, still ignore case. `v3.lowercase: true` adds `<field>.lowercase`, folded with `keyword_normalizer`, and those reads use that subfield. Shipped `name`, every `name_<degree>`, and `qualifiedName` set it. Other keywords keep the slower fallback: a case-insensitive term, or a second wildcard on the lowercased pattern. The default leaves the subfield unmapped. A quoted wildcard or a group stays a query string. Sorting on a keyword field on Search V3 now uses raw value order, so uppercase values sort before lowercase ones. Parsed URN names, `__urn_name`, and `.lowercase` subfields keep their normalized values. **Action:** none if Search V3 write (`ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED`) was never turned on. Otherwise rebuild the V3 indexes with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` on the next system update. The V2 indexes are preserved and still map `.keyword`. A rollback sets `ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED=false` and reads those V2 indexes again. An older GMS that keeps V3 reads on still queries `.keyword` on the rebuilt V3 index, so that V3 search returns an empty result set. See [Search and Graph Reindexing](./restore-indices.md). A custom Search V3 mapping configuration that adds `fields.keyword` should remove it.

- [#20404](https://github.com/datahub-project/datahub/pull/20404) **(Spark lineage / JDBC)** `acryl-spark-lineage` now bundles OpenLineage 1.55, which (since OpenLineage 1.54) stops repeating the database for JDBC tables that are already fully qualified. With a JDBC URL such as `jdbc:postgresql://host:5432/app`, a read, query or write that references `app.public.orders` was previously named `app.app.public.orders` and is now named `app.public.orders`, so its dataset URN changes from `urn:li:dataset:(urn:li:dataPlatform:postgres,app.app.public.orders,<env>)` to `urn:li:dataset:(urn:li:dataPlatform:postgres,app.public.orders,<env>)`, which matches the URN DataHub's own Postgres source emits. SQL Server cross-database references use the table's own database: `otherdb.dbo.orders` read through a connection with `databaseName=app` changes from `app.otherdb.dbo.orders` to `otherdb.dbo.orders`. Names with one or two parts (`orders`, `public.orders`) and MySQL names are unchanged. Existing lineage against the old URNs is not migrated automatically. **Action:** after deploying the upgraded agent, re-run affected Spark jobs, verify the new edges, then remove stale edges or the old doubled-database dataset entities using your normal lineage and entity cleanup process. The same upgrade also emits lineage that was missing before: JDBC reads whose `dbtable` has an alias or a join (`public.orders AS o`, `orders o JOIN customers c ON ...`) now report the tables they read, Structured Streaming `toTable()` writes to V2 tables now report their output table, and with `spark.datahub.coalesce_jobs=false` metadata-only DELETEs on DSv2 tables produce one DataJob per target table (`<app>.delete_from_table.<table>`) instead of a single shared job.

- [#19534](https://github.com/datahub-project/datahub/pull/19534) **(Ingestion / Azure Data Factory)** When execution history shows a Copy activity reading several distinct tables and writing several distinct tables (for example a Copy activity inside a `ForEach`), each source/sink pair now gets its own `DataJob`. Before, all of them were added to the activity's one `DataJob`, which showed every source feeding every sink. The activity's own `DataJob` no longer lists the placeholder ADF dataset in that case. Pairs per activity are capped by the new `max_dynamic_lineage_pairs_per_activity` (default 50, maximum 500); lineage for pairs over the cap is not emitted, and the report shows a "Dynamic Lineage Pair Cap Exceeded" warning. Activities where only the source or only the sink varies are unchanged. Auto-mapped column lineage now uses the sink's column names as stored in DataHub, and skips columns missing from the sink schema DataHub has. **Action:** none required. Enable `stateful_ingestion` with `remove_stale_metadata` so per-pair `DataJob`s for pairs that stop running are removed; raise `max_dynamic_lineage_pairs_per_activity` if the warning appears.

- [#20821](https://github.com/datahub-project/datahub/pull/20821) **(Ingestion / dbt)** With `target_platform: dremio`, dbt now names Dremio datasets the way the Dremio source does: `dremio.<path>`, lowercased, without dbt-dremio's `no_schema` folder (for example `dremio.my_source_s3.materialize.orders` instead of `my_source_s3.materialize.orders`). **Action:** if you set `include_database_name: false` with a Dremio target, remove it; the URNs can't match otherwise. With stateful ingestion, the old datasets are soft-deleted after the next run; otherwise remove them with `datahub delete`.

- [#20821](https://github.com/datahub-project/datahub/pull/20821) **(Ingestion / Dremio)** View lineage no longer doubles the prefix (`dremio.dremio.…`), so views now link to their real upstreams. Upstream dataset names parsed from SQL are now lowercase, like every other dataset name the Dremio source emits. **Action:** none.

- [#20918](https://github.com/datahub-project/datahub/pull/20918) **(UI / Ingestion)** The redesigned ingestion experience is now the only one. The Manage Data Sources page always uses the new layout, and creating, editing and viewing a source's run details open as full pages instead of the old "Edit Data Source" pop-up. The `SHOW_INGESTION_PAGE_REDESIGN` and `INGESTION_ONBOARDING_REDESIGN_V1` environment variables no longer have any effect. **Action:** remove these variables from your deployment configuration. If you had set either one to `false` to keep the older screens, those screens are no longer available.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** Folder containers now follow Strategy Web's hierarchy (`GET /api/folders/preDefined`): the internal "Reports" folder takes its label "Shared Reports", and the project root folder and "Public Objects" are omitted, with their children moved up a level. This is on by default (`use_predefined_folder_names: true`) and changes folder container URNs; the old containers become stale (soft-deleted with stateful ingestion). If that lookup fails, the project's dashboards and reports are skipped and the run reports a failure rather than filing them under different containers. **Action:** set `use_predefined_folder_names: false` to keep the previous container URNs, or on a server without that endpoint.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** Personal folders (each user's tree under the project's "Profiles" folder, such as "My Reports") are now skipped by default, together with the dashboards, documents and reports filed there. Previously they were ingested, and a `folder_pattern` deny on "My Reports" only moved their contents up a level. With stateful ingestion, previously ingested personal content is soft-deleted on the next run. **Action:** set `include_personal_folders: true` to keep ingesting it.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** Report Services documents (object subtype 14081) now get the `Document` subtype instead of `Dossier`, and intelligent and super cubes (object subtypes 776/779) get `Cube` instead of `MicroStrategy Dataset`. Dossiers and documents share subtype 14081 and are now told apart by the object's `viewMedia` flags, so some objects previously typed one way change to the other. URNs are unchanged. **Action:** update saved searches and views that filter on `Dossier` or `MicroStrategy Dataset`.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** An attribute shown with a single form now uses its bare name as the field path (for example `Region Number` instead of `Region Number.NUMBER`), matching Strategy's grid headers; previously the form name was appended unless the form was the ID or repeated the attribute name. Dataset fields are also emitted in the order Strategy's Datasets panel lists them (attributes, then metrics) instead of alphabetically. The changed field paths give those fields new schema field URNs, so field-level documentation, tags and terms on them do not carry over. **Action:** set `dataset_field_order: alphabetical` to keep the previous order; re-apply field-level metadata on affected attributes.

### Known Issues

### Potential Downtime

- [#21030](https://github.com/datahub-project/datahub/pull/21030) **(GMS / Search)** Search stays up through an upgrade that has existing Search V2 indices, because search keeps serving V2 until the V3 indices are marked complete. The one planned cutover is the restart of GMS, the MAE consumer, and the MCE consumer together after catch-up marks them complete. Plan that restart. After that cutover, a missing V3 alias, or one whose listing or mapping cannot be read, stops GMS and the consumers. An `incomplete` index is served. A lost index or a restore leaves that index empty, the same state search has today for that operation, and there is no automatic fallback to V2. With incremental reindex on, the non-blocking fill copies the rows and catch-up marks the index complete. With it off, the index stays empty until RestoreIndices has run and its events have been consumed. While the policy index has no documents, requests other than the system actor and a user viewing their own page are denied. See [Moving search to V3](../how/upgrading-datahub.md#moving-search-to-v3).

### Deprecations

- [#21359](https://github.com/datahub-project/datahub/pull/21359) **(Search)** The `minScore` search flag is deprecated. On the cosine engines that hybrid read allows it compares the engine score, (1 + cosine) / 2, from 0 to 1. On semantic search a hit below it is dropped, and on document rerank a row below it keeps its keyword position. Search templates add `retrieval.minSimilarity`, a raw cosine, on the vector leg and `knn.blendFloor` on rerank. Until the flag is removed, both the flag and the template floor apply. **Action:** none; the flag keeps working.

- **(MCP)** The standalone [`mcp-server-datahub`](https://github.com/acryldata/mcp-server-datahub) is deprecated. **Action:** replace `uvx mcp-server-datahub@latest` with `uvx --from datahub-core-mcp-tools datahub-mcp-stdio` (it reads the same `DATAHUB_GMS_URL` / `DATAHUB_GMS_TOKEN` or `~/.datahubenv`), or point clients at DataHub's own `/mcp` endpoint. For a shared `mcp-server-datahub-http` deployment, verify Metadata Service Authentication is on and set `DATAHUB_AI_AUTH_MODE=required` before switching clients to `/mcp`. See [Migrating from `mcp-server-datahub`](../features/feature-guides/mcp.md#migrating-from-mcp-server-datahub).

- [#20825](https://github.com/datahub-project/datahub/pull/20825) **(Ingestion / Airflow plugin)** Passing a `MetadataChangeEvent` to `DatahubEmitterOperator` or to a DataHub hook's `emit()` is deprecated, and so is the operator's `mces=` argument, renamed to `mcps=`. Both still work and emit a `DeprecationWarning`; see the Breaking Changes entry for how an MCE is now sent. **Action:** pass `MetadataChangeProposalWrapper` objects to the operator as `mcps=`, as the `lineage_emission_dag.py` example does.

- [#20918](https://github.com/datahub-project/datahub/pull/20918) **(GraphQL)** The `showIngestionPageRedesign` and `ingestionOnboardingRedesignV1` fields of `FeatureFlagsConfig` are deprecated and always return `true`. They will be removed in a future release.

- [#20962](https://github.com/datahub-project/datahub/pull/20962) **(Ingestion / Kafka emitter, Airflow)** Emitting a `MetadataChangeEvent` with `DatahubKafkaEmitter` (`emit` or `emit_mce_async`) is deprecated. **Action:** emit `MetadataChangeProposalWrapper` instead.

### Other Notable Changes

- [#21556](https://github.com/datahub-project/datahub/pull/21556) **(Ingestion / dbt Cloud)** With `auto_discovery` enabled, a node that several discovered jobs return is now ingested once, with the metadata of the most recent run that actually built it, or, when no discovered job built it, of the most recently started run that saw it. Before, the copy from whichever job dbt Cloud listed last replaced the others, so owners, domains and structured properties taken from dbt `meta` could silently revert to an older job's values. dbt test results from every discovered job are now kept (before, only one job's), and each exposure is ingested once instead of once per job. The ingestion report shows how many copies were seen and lists the nodes no job built. `auto_discovery.job_type_pattern` can exclude jobs by dbt Cloud job type, and projects with more than 100 jobs are no longer silently truncated. **Action:** none for most users; the next run replaces stale dbt-sourced metadata with the building job's. To keep the previous behaviour while you check, set `auto_discovery.node_merge_strategy: last_job_wins`.

- [#21554](https://github.com/datahub-project/datahub/pull/21554) **(Ingestion / Grafana)** Grafana ingestion no longer stops or runs forever when Grafana returns unexpected data. Dashboards, search results and panels that cannot be read are skipped and listed as warnings in the ingestion report (`Dashboard Fetch Error`, `Dashboard Parse Error`, `Dashboard Search Result Skipped`, `Panel Skipped`); one bad panel no longer drops the other panels on its dashboard. A dashboard search response that is not a list is reported as a `Dashboard Search Error` failure, and if Grafana keeps returning the same full page, paging stops with a `Paging Stopped` failure. If stateful ingestion removes stale metadata, a run that skips dashboards is also marked as failed and removes no stale metadata, so that the skipped dashboards are not deleted from DataHub. `skip_text_panels: true` now takes effect; before, text panels were still ingested as charts. **Action:** none. Expect new warnings in the report where these problems were previously silent or stopped ingestion. If you set `skip_text_panels: true`, text-panel charts ingested earlier are removed as stale on the next run with stale-metadata removal on.

- [#18483](https://github.com/datahub-project/datahub/pull/18483) **(Ingestion / Grafana)** Grafana dashboards are now placed in a folder only when that folder is ingested in the same run ([#18260](https://github.com/datahub-project/datahub/issues/18260)). Dashboards in the General folder, in a folder excluded by `folder_pattern`, or in a nested folder no longer point at a folder that does not exist. A dashboard whose folder was not ingested is listed in the ingestion report under the `Dashboard folder not ingested` warning. A folder without a title is now named after its uid or id, and a folder Grafana returns without an id is skipped with a `Folder Parse Error` warning instead of stopping ingestion. If stateful ingestion removes stale metadata, a run that skips such a folder is marked as failed and removes no stale metadata at all, so that the folder is not deleted from DataHub. Later runs do the same until the folder is fixed in Grafana. **Action:** optional cleanup. Dashboards ingested earlier into the General, excluded or nested folders still point at a folder that does not exist; in DataHub these dashboard containers show a parent folder that cannot be opened. To remove that link, delete the `container` aspect of each such dashboard container: `curl -X DELETE "<gms_url>/openapi/v3/entity/container/<url-encoded dashboard container urn>/container" -H "Authorization: Bearer <token>"` (`datahub delete --aspect` only handles timeseries aspects).

- [#20247](https://github.com/datahub-project/datahub/pull/20247) **(Ingestion / Sigma)** A column of a Sigma Data Model join element that reads a join key now also gets column lineage from the other side's key, marked with transformOperation `JOIN_KEY` and scored 0.7 (0.6 for an outer join). The other side is added as an upstream of the element. **Action:** none. Set `extract_data_model_spec_lineage: false` to turn this off; that also turns off union lineage.

- [#20466](https://github.com/datahub-project/datahub/pull/20466) **(Sigma ingestion)** A Data Model column with an empty formula now gets column lineage to the warehouse column Sigma's column id names. These columns previously had none. A column whose formula is not empty but reads no other element or table (a constant, only parameters, or only columns of its own element) still gets none, and a column whose id does not name a warehouse column is not matched to other elements by name. Such an empty-formula column whose warehouse table cannot be resolved, for example on a connection DataHub cannot map, now counts once per column under `data_model_element_fgl_warehouse_passthrough_deferred`, so that counter can rise. That counter no longer counts a column whose id does not name a column of one of its element's own source tables, or names a Sigma Dataset this run ingested, since nothing failed there. Among same-named columns of an element, a whitespace-only formula no longer outranks one with no formula, which can change which of them lands in the schema. **Action:** none. Expect more warehouse column lineage on Data Model elements.

- [#20508](https://github.com/datahub-project/datahub/pull/20508) **(Sigma ingestion)** A chart column that no formula reference resolves by name, and so pointed at itself, now gets column lineage when Sigma's workbook schema names another chart's column by id. The upstream chart is also added to the chart's inputs. Only exact references are used: a column of another element on the workbook, where exactly one element shows that sheet; references to warehouse tables, Data Models or the column's own element are ignored, and a schema that leaves out any element the run ingested is not used at all (`workbook_schema_incomplete`). This adds one Sigma API call (`/v2/workbooks/{id}/schema`, counted in `workbook_schema_fetched`) per workbook with two or more charts that has such a column; other workbooks make no new call. That endpoint is deprecated by Sigma; if it fails, the column keeps pointing at itself, `workbook_schema_fetch_failed` counts it and the report carries a warning. A 410, or a 403 or 404 for three different workbooks, before any workbook's schema has been read means the endpoint is gone or refused, and stops the call for the rest of the run (`workbook_schema_skipped` counts the workbooks not asked); other failures affect only their own workbook. A schema in a shape the connector does not recognise is not used, counted in `workbook_schema_incomplete`, and reported once as a warning. The new option `resolve_chart_refs_from_workbook_schema` (default `true`) turns this off. **Action:** none. Expect fewer self-referencing chart columns; set `resolve_chart_refs_from_workbook_schema: false` to keep the previous behaviour and make no `/schema` calls.

- [#20415](https://github.com/datahub-project/datahub/pull/20415) **(Sigma ingestion)** When a Data Model element reads a warehouse table that the Data Model's own lineage does not list, the connector now looks the table up in Sigma and emits the warehouse upstream and column lineage that were previously skipped. The lookup is two Sigma API calls per such table per run: one by the id the element names, and one for the table's connection, which supplies the platform and database coordinates exactly as for tables the lineage does list. It also runs, as one call, for any other Sigma object an element reads that this run did not ingest, including Sigma Datasets excluded by `workspace_pattern`; those yield no lineage. A table on a connection DataHub cannot map gets no edge and is counted under `dm_element_warehouse_unknown_connection`. New report counters: `dm_element_warehouse_resolved_by_url_id`, `dm_element_warehouse_url_id_unresolvable` (the table is deleted or not visible to the credential) and `dm_element_warehouse_url_id_lookup_failed`. **Action:** none. Expect more warehouse lineage on some Data Model elements and, on tenants where elements read objects the run does not ingest, more Sigma API calls.

- [#20182](https://github.com/datahub-project/datahub/pull/20182) **(Ingestion / Sigma)** Sigma Data Model union elements now get column lineage from every branch: a column reading a union's output names the output in its formula, not a branch. The connector reads each Data Model's `/spec` for this, which adds one API call per Data Model and is on by default through the new `extract_data_model_spec_lineage` option. It needs no new permission, and a failed call is counted in `data_model_spec_fetch_failed` and reported with each model's status, without failing the run; a 410, or a 403/404 from 3 Data Models before any call succeeds, stops the call for the rest of the run and counts the models skipped in `data_model_spec_skipped`. **Action:** none. Expect more column lineage on Sigma Data Models with unions; set `extract_data_model_spec_lineage: false` to skip the extra call.

- [#20180](https://github.com/datahub-project/datahub/pull/20180) **(Ingestion / Sigma)** A Sigma Data Model column whose formula reads a sibling element that Sigma's element lineage does not list used to lose that column lineage. It now gets it when that sibling is the only element of that name with the referenced column, and the sibling is added as an upstream of the element. The edge carries a `confidenceScore` of 0.8. It is skipped when the name may mean something else (another Data Model or custom SQL the element reads, a warehouse table or Sigma Dataset it reads or one whose name could not be looked up, or the element itself), when the owner is uncertain (including when the Data Model's `/columns` listing came back incomplete), when the edge would make a cycle, and when none of the element's upstreams resolves. With `ingest_datasets: false`, a Sigma Dataset's name is known only if the element's columns on it name it, so an element that reads a Sigma Dataset is otherwise not recovered. The counters are `data_model_element_fgl_orphan_recovered` and `data_model_element_intra_upstreams_recovered`. A column whose listed upstream element came back with no columns is now reported as `data_model_element_fgl_upstream_schema_unavailable`, with a warning naming the upstream and its Data Model, instead of as an unknown column. **Action:** none. Expect more column lineage on Sigma Data Models; if the new warning appears, check for a failed `/columns` fetch on that Data Model.

- [#21359](https://github.com/datahub-project/datahub/pull/21359) **(Search / Search V3 templates)** The search template model gains the semantic search fields: `retrieval.combine`, `querySource`, `anchor`, `profileScore`, `minSimilarity`, and `vectorBody`, plus `profiles`, `scope`, and route `match`. A template that sets one must declare `apiVersion: 2`, so an earlier release rejects it instead of ignoring the field. This release stores them and fails a selected template that needs one it does not run, except a `keywordRerank` rung, which binds whether or not document rerank is available and keeps its keyword order. A later release that seeds `keywordRerank` templates can roll back to this one without keyword searches failing. **Action:** none.

- [#21116](https://github.com/datahub-project/datahub/pull/21116) **(GMS / Search)** New `siblingGroups` GraphQL query, used by the search "Show siblings" option and the dataset "Composed of" section. It is off by default: set `GRAPHQL_QUERY_MAX_SIBLING_GROUP_URNS` above 0 (the search UI sends up to 30 urns per page) to turn it on. Each request walks up to 1,000 sibling-group members per dataset, and with view authorization on (`VIEW_AUTHORIZATION_ENABLED`) it view-checks every member, so test it on your largest sibling groups before enabling. **Action:** none unless you want the feature.

- **(Quickstart / Frontend / MCP)** DataHub serves MCP at `/mcp` on the UI's address (`http://localhost:9002/mcp` on a quickstart). A new `datahub-ai-service` container (`acryldata/datahub-ai-service`, port 9005, bound to loopback on quickstart) runs the tools, and the frontend proxies to it when `DATAHUB_AI_SERVICE_URL` is set. Quickstart runs it; the Helm chart deploys it with `global.datahub.ai.enabled`. Authentication follows GMS: each client sends its own personal access token, or, with authentication off, calls run as the system user with write tools on. MCP is on by default on GMS and Quickstart. Helm sets the GMS flag from `global.datahub.ai.enabled` and `global.datahub.ai.mcpServer.enabled`. **Action:** if you deploy GMS without the AI service or want to disable MCP, set `MCP_SERVER_ENABLED=false` on GMS. Keep Quickstart local. For remote access, deploy DataHub for production with Metadata Service Authentication enabled and set an ingress idle timeout that allows long `/mcp` requests. See the [MCP Server guide](../features/feature-guides/mcp.md#self-hosted-mcp-server-usage).

- [#21155](https://github.com/datahub-project/datahub/pull/21155) **(Ingestion / datahub-gc)** The soft-deleted entity cleanup no longer hard-deletes a soft-deleted container that still has child entities, including soft-deleted, draft or hidden ones (on a server without the `includeHiddenLifecycleStages` search flag, hidden children are not counted). Hard-deleting it left every child linked to a container that no longer exists (before #20589, it removed the link altogether), so the subtree could not be restored. Such containers now stay soft-deleted, are counted in `num_soft_deleted_containers_retained_with_children`, and are listed in the run report. A subtree that is soft-deleted as a whole is now removed one level per run, children first, so a tree N levels deep takes N runs. **Action:** none. Restore the container to bring its subtree back, or delete its children so a later run can remove it.

- [#20589](https://github.com/datahub-project/datahub/pull/20589) **(Ingestion / datahub-gc, CLI)** When the soft-deleted entity cleanup hard-deletes an entity, it now removes references to it only for the types `datahub delete --hard` already handles this way: tags, users, groups, domains, glossary terms and nodes, forms and roles. Before, it did this for every type, which could delete data from entities that still exist. Purging a data flow hard-deleted all of its data jobs, including live ones, and purging a container removed the parent link from all of its children. References to other purged entities, such as a dataset listed in another dataset's upstream lineage, now stay in place, as they already do after `datahub delete --hard`. Both commands now also remove references before the hard delete rather than after, so the cleanup no longer misses them. Roles can now be soft-deleted. **Action:** none.

- [#21162](https://github.com/datahub-project/datahub/pull/21162) **(GMS / Registry APIs)** All entity and lineage registry OpenAPI routes now allow any authenticated actor to read schema metadata (entity types, aspect names and versions, field and annotation specs), including ordinary ingestion and service tokens. No instance data is exposed, and authentication is still required. **Action:** to require **Manage System Operations** as before, set `REGISTRY_API_AUTHENTICATED_READ_ENABLED=false` on GMS and restart. The setting defaults to `true`.

- [#21096](https://github.com/datahub-project/datahub/pull/21096) **(GMS / Lineage)** With `LINEAGE_COUNT_ONLY_ENABLED` on, lineage counts on search cards and sidebars stay fast for large sibling groups: the group's members are read in batches, and up to 1,000 of them are counted together (in a larger group, the members beyond that can appear in the group's own counts). When a group's lineage is too large to count exactly, the total is an estimate and can be noticeably higher than the true number. A `lineage` request that doesn't ask for `relationships` is answered from counts: it returns the requested `start`, `count` 0 and the totals. **Action:** none.

- [#21101](https://github.com/datahub-project/datahub/pull/21101) **(Ingestion / GitHub documents)** With `enable_okf: true`, Markdown pages inside an OKF bundle (a directory whose `index.md` declares `okf_version`, or a root listed in `okf_bundle_roots`) whose frontmatter has a non-empty string `type` are now imported as OKF concepts. The document text no longer includes the frontmatter. `title`, `type`, `owners`, `tags` and `glossary_terms` become the document's title, subtype, owners, tags and glossary terms. Owners, tags and terms added in DataHub are kept, and the file's own values follow later changes to the file. Search gains OKF type and status filters. Each bundle file is re-imported once after upgrading. **Action:** set `enable_okf: true` to opt in on a server that supports the `okfProperties` aspect. OKF import is off by default; files retain their full text, including frontmatter, otherwise.

- **(GMS / Search V3 has-value filters)** A has-value boolean with no `searchLabel` and one source, such as `hasCertification`, `hasSiblings`, or `hasRowCount`, is a root boolean on Search V3 again. It stores `true` or `false` as in Search V2, so a false filter matches entities whose value was cleared, not ones that never had one. Facets and sorts on these names work again. Booleans shared through a `searchLabel`, such as `hasDescription` or `hasOwners`, are unchanged. **Action:** the new boolean is added to existing V3 indices in place, with no reindex. Documents written before the upgrade have no value for it until they are written again, so run restore indices to fill them.

- [#20904](https://github.com/datahub-project/datahub/pull/20904) **(System update / Structured properties)** System-update and LoadIndices now build structured property index mappings from the property definitions whenever structured properties are enabled (`ENABLE_STRUCTURED_PROPERTIES_HOOK`, default `true`), not only with `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true`. Previously a reindex kept each index's live structured property mappings, including fields of removed properties and types that dynamic mapping had locked in. Now a reindex rebuilds those fields from the definitions, so fields of removed properties are dropped and wrong types are corrected, unless the engine rejects the definitions' fields (see the total-fields limit below). Whether such a difference starts a reindex by itself is unchanged: that needs `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`, and a type or `copy_to` mismatch also needs `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX` or `ENABLE_STRUCTURED_PROPERTIES_COPY_TO_MISMATCH_REINDEX` (both default `true`). Otherwise the difference waits for the next reindex, and system-update logs it for each affected index. A reindex drops the fields of soft-deleted properties and of any definition system-update cannot map, which it logs as an error. After restoring a soft-deleted property, re-save its definition and run RestoreIndices to make its values searchable again; a property system-update cannot map, such as one whose qualified name contains a space, has to be recreated under a new name. Each upgrade that needs the definitions reads them from the aspect table, which on Cassandra is a filtering scan and on PostgreSQL a full table scan unless the database uses the C collation. System-update logs how long the read took, and if the read fails, so does the upgrade. The blocking system-update reads them as it starts, so a failed read there stops it before any upgrade runs.

  **In-place updates.** System-update now adds the structured property fields an index lacks in place, also when nothing else on the index changes or while other mapping changes wait for a reindex, and it never changes an existing one. A change to an existing field's parameters, such as its `ignore_above`, waits for a reindex, and system-update logs it. That put also sets the structured property container to `dynamic: false` on an older index where it is still `true`, so a value for a property with no field from its definition is no longer mapped with a guessed type. Saving a definition now adds its fields even while another mapping change is pending on the index.

  **Total-fields limit.** A reindex or a newly created index now gets a field for every active definition. When those fields exceed the index's total-fields limit, creating a new index fails. A reindex falls back to the structured property fields the live index has, as it did before, and logs an error naming the fields it left out. When the live fields differ from the definitions in a way that starts a reindex (a removed property, or a type or `copy_to` mismatch, with `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`), it fails instead, as before, because falling back would start the same reindex on every run. Unless incremental reindex is on (`ELASTICSEARCH_BUILD_INDICES_INCREMENTAL_REINDEX_ENABLED`), system-update blocks writes to an index before reindexing it, and a reindex that fails leaves that block in place: raise the limit and run system-update again, or remove the block with `PUT <index>/_settings {"index.blocks.write": false}`. The limit counts subfields, so one property can take several fields. It is 1000 by default on Search V2 indices. Search V3 indices share one mapping that carries the definitions of every entity type, under `ELASTICSEARCH_ENTITY_INDEX_V3_MAX_FIELDS_LIMIT` (default 5000).

  **Action:** none required for values written from now on. When system-update adds structured property fields to an index whose documents may already hold values for them, it logs a warning naming the fields; those values stay unsearchable until RestoreIndices rewrites the documents, so run RestoreIndices for the affected entity types. If an entity type has that many structured property fields, raise its limit first with `ELASTICSEARCH_INDEX_BUILDER_ENTITY_SETTINGS_OVERRIDES`, for example `{"dataset": {"mapping": {"total_fields": {"limit": 2000}}}}` (use `ELASTICSEARCH_INDEX_BUILDER_SETTINGS_OVERRIDES` with the index name for a semantic index). These settings apply when an index is created or reindexed; an existing index already at its limit needs `index.mapping.total_fields.limit` raised on the index itself before a definition upsert or system-update can add fields to it, and incremental reindex fails instead of filling such an index where it stands without them. To rebuild the affected indices now, run system-update once with `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`, with `ENABLE_STRUCTURED_PROPERTIES_HOOK` left at its default `true`. To keep building them from the live mappings instead, set `ENABLE_STRUCTURED_PROPERTIES_HOOK=false` on the system-update job only; the job then also skips structured property mapping updates for the index writes it makes itself.

- #12825 **(Ingestion / BigQuery)** New opt-in option to skip profiling of long-idle tables. `profiling.skip_stale_tables` (default `false`) skips profiling for tables not modified within `profiling.staleness_threshold_days` (default `365`), judged by BigQuery's `last_modified_time`. When enabled, skipped tables are surfaced in the ingestion report under the warning "Profiling skipped for stale table". **Action:** none — profiling of all tables is unchanged by default. Set `profiling.skip_stale_tables: true` to skip archived or abandoned tables, and adjust `profiling.staleness_threshold_days` to taste.

- #12825 **(Ingestion / BigQuery)** Profiling now caps how much data each profiling query scans by default. `profiling.profiling_row_limit` defaults to `1000000`, so the generated profiling SQL is limited to scanning 1M rows and row-count-based metrics may reflect that capped sample on very large tables. **Action:** set `profiling.profiling_row_limit: 0` to remove the limit (a safety cap still applies to unpartitioned tables above ~1M rows).

- #12825 **(Ingestion / BigQuery)** New opt-in option to restrict profiling of partitioned tables to a recent window. `profiling.partition_datetime_window_days` defaults to `null` (windowing disabled). When set to a number of days, only partitions within that many days of the selected partition date are profiled. **Action:** none — the full selected partition is profiled by default. Set `profiling.partition_datetime_window_days` to a number of days to focus profiling on recent data and reduce scan cost.

- [#20824](https://github.com/datahub-project/datahub/pull/20824) **(Ingestion / Dremio)** With `include_query_lineage: true`, Dremio job history no longer overrides the catalog. When the catalog has a view's current definition, its lineage comes only from that definition: an older `CREATE [OR REPLACE] VIEW` in job history no longer adds upstreams the view used to have, and no longer produces a create operation or a Query entity for the view. A table that matches `schema_pattern` / `dataset_pattern` but is no longer in Dremio (dropped, or temporary) no longer gets lineage, usage, operations or `status` aspects from old queries that wrote to it, so it no longer reappears as a live dataset and stateful ingestion can soft-delete it. It still shows as an upstream of live datasets that read from it, and Query entities may still list it among their subjects. Queries against `sys` and `INFORMATION_SCHEMA` tables, which the catalog never ingests, likewise no longer produce usage or operations for them. If the dataset fetch was incomplete or returned no datasets, query lineage is not limited this way for that run. When the fetch was complete, the ingestion report lists the tables it kept out this way under `lineage_dropped_not_in_catalog` and counts skipped view statements in `num_view_ddl_queries_skipped`.

- [#20267](https://github.com/datahub-project/datahub/pull/20267) **(Ingestion / SQL parsing)** The SQL parser library (sqlglot) is upgraded to 30.22. On Redshift, and on SAP HANA with `include_query_usage` enabled, a query that calls `DATE_PART` with a literal unit, such as `DATE_PART('day', created_at)`, gets a new query ID after the upgrade. It shows up in DataHub as a new query, and its earlier history stays under the old ID. Other queries keep their IDs. No action is needed.

- [#20777](https://github.com/datahub-project/datahub/pull/20777) **(Ingestion / Snowflake)** Certificate-based OAuth (`oauth_config.use_certificate: true`) now works. The connector passed the public and private keys to the token request in the wrong order, so authentication with a certificate always failed.

- [#20470](https://github.com/datahub-project/datahub/pull/20470) **(GMS / Data Products)** `api`, `application`, `service`, `repository`, `aiAgent` and `agentSkill` can now be Data Product members and are filterable and faceted by Data Product in search. The Data Product assets backfill step is renamed to `data-product-assets-from-properties-v2`, so it runs once more on the next system update and adds the asset-side `dataProducts` entry for existing `api` memberships (assets that already have it are skipped). **Action:** none; to force a later re-run, set `REPROCESS_DATA_PRODUCT_ASSETS=true`.

- [#20452](https://github.com/datahub-project/datahub/pull/20452) **(GMS / Lineage)** New opt-in feature flag `LINEAGE_COUNT_ONLY_ENABLED` (default `false`). When on, GraphQL `lineage` requests that select only `total` and `filtered` (search cards, data product asset lists, sidebars) are answered with one count aggregation over the entity and its siblings instead of walking every sibling's edges, so the cost no longer grows with the size of a sibling group. Counts change in two ways when the flag is on: `total` counts distinct neighbouring entities rather than edges, so an upstream reached through several siblings counts once; and for a sibling group whose lineage is larger than one page (100 relationships), the count shown on cards (`total - filtered`) no longer over-counts upstreams the members share. For a single entity, and for a sibling group whose lineage fits in one page (for example a dbt model and its warehouse table), the count shown on cards is the same as before.

- [#20785](https://github.com/datahub-project/datahub/pull/20785) **(Ingestion / Feast, Mode, Business Glossary, Azure AD, Delta Lake, LDAP, SageMaker, Hive Metastore)** These sources now send each aspect separately instead of one snapshot per entity. With the `set_attribution` transformer, Feast, Azure AD, LDAP, business glossary and SageMaker ML entities used to be dropped with a logged error, and Mode, Delta Lake and Hive Metastore entities that carried tags, owners or glossary terms lost their other aspects; they are now written in full. With the REST sink in `SYNC` or `ASYNC` mode, an aspect the server rejects no longer stops the entity's other aspects from being written. Work unit IDs in failure reports now name the aspect, and ingestion report counts and the REST sink's `max_per_batch` count aspects instead of entities. **Action:** none.

- [#20758](https://github.com/datahub-project/datahub/pull/20758) **(Ingestion / dbt)** The `tags_to_structured_properties` transformer now applies to dbt datasets. Before, dbt sent each dataset as one snapshot, which cannot hold structured properties, so the properties the transformer built from tags were dropped. dbt now sends each aspect separately, and they are written. The transformer writes the whole `structuredProperties` aspect, so on a dbt dataset it replaces any structured properties set by `meta_mapping` (`add_structured_property`). **Action:** none, unless a dbt recipe uses both. In that case the `meta_mapping` structured properties are lost, even ones the transformer does not set; set all of a dataset's structured properties through one of the two.

- [#20638](https://github.com/datahub-project/datahub/pull/20638) **(Ingestion / Glue)** Tables shared through a Lake Formation resource link (database-level or table-level) now also get column-level lineage to the shared table in the owning account: each column links to the same-named column of the owner's table. This is on by default through `include_column_lineage` and is additive: dataset URNs and the existing table-level lineage edges are unchanged. A link only gets column lineage when it has a schema. **Action:** none required. To turn it off, set `include_column_lineage: false`; note that this also turns off column-level lineage to the table's storage location.

- [#20699](https://github.com/datahub-project/datahub/pull/20699) **(Ingestion / ODCS)** ODCS datasets now show the contract's guidance for AI and analysts (instructions, constraints, verified questions and answers), and columns list their allowed values. Unquoted dates and timestamps in a contract (for example `contractCreatedTs: 2024-01-01T10:00:00Z`) are now read as text, so a contract that was rejected because of one now ingests. **Action:** none. Descriptions update on the next ingestion run; descriptions edited in DataHub are not affected.

- [#20697](https://github.com/datahub-project/datahub/pull/20697) **(Ingestion / ODCS)** ODCS datasets and columns in DataHub now show more of the contract's text: a table's grain and the contract's purpose, usage and limitations on the dataset, and how each column is derived on the column. SQL quality checks that refer to the table as `{object}` now name the real table once the table is bound (and, with `verify_physical_urns_exist`, found in DataHub), unless an override's name may start with a platform instance the contract's server doesn't account for. A `physical_urn_overrides` value that is not a dataset URN, has an env DataHub doesn't use (such as lowercase `prod`) or contains a `${VAR}` now leaves that table unbound with a warning, instead of being written as its physical link or failing the file. **Action:** none for most recipes; correct any `physical_urn_overrides` value these warnings name. Descriptions update on the next ingestion run; descriptions edited in DataHub are not affected.

- **(Ingestion / SQL Server)** With `convert_column_urns_to_lowercase: true`, the `mssql` and `mssql-odbc` connectors now emit column profiles (`datasetProfile.fieldProfiles[].fieldPath`) in lowercase, matching the lowercased `schemaMetadata` field paths. Previously profiles kept the database's casing (for example `AccountID` alongside a schema field `accountid`), so column statistics did not attach to the schema field and column assertions evaluated against the stored profile failed with "Unable to find dataset field profile". **Action:** none — re-run ingestion with profiling enabled and the next profile will line up. Recipes without `convert_column_urns_to_lowercase` are unchanged.

- **(GMS / File uploads)** Opening an uploaded documentation file now looks it up under the configured `DATAHUB_S3_ASSET_PATH_PREFIX`. Before, viewing always looked under the default `product_assets` folder, so with a custom prefix files uploaded but could not be opened. New uploads also record the key they were stored under, so deleting the asset that references a file now removes the right object from storage. **Action:** none with the default prefix. If you changed the prefix after files were uploaded, move the older files from the old prefix to the configured one (for example `aws s3 mv s3://<bucket>/product_assets/ s3://<bucket>/<prefix>/ --recursive`). Files uploaded under a custom prefix before this release keep a `product_assets/...` key in DataHub, so deleting the asset that references one leaves its object in storage; remove those objects by hand if needed.

- **(GMS / Lifecycle stages)** DataHub now bootstraps six lifecycle stages for glossary terms: Published, Draft, In Review, Rejected, Deprecated, and Archived. Draft, In Review, Rejected, and Archived terms are hidden from default search. A stage that already exists with the same URN (for example, one created from the earlier commented-out examples) is left unchanged. Nothing changes for a term until a stage is set on it. **Action:** none.

- **(GMS / Glossary versioning)** Glossary terms can be versioned (`versionProperties`). With entity versioning on (`ENTITY_VERSIONING_ENABLED=true`), the new `createGlossaryTermVersion` mutation creates a term and links it to a version set, by default copying the previous version's metadata. When a DRAFT lifecycle stage applies to glossary terms, the new version starts in DRAFT so the previous one stays the latest until it is published. When the latest version of any versioned entity moves into a lifecycle stage with `hideInSearch`, the newest visible version becomes the latest. When a version returns to a visible stage and is the newest visible version, it becomes the latest again. **Action:** none.

- [#20280](https://github.com/datahub-project/datahub/pull/20280) **(GMS / Upgrades / rollback)** After a zero-downtime upgrade is rolled back, the previous version can now work with data the newer version wrote instead of failing on it, when unknown-data tolerance is turned on (off by default, see below). Entity types and aspects it doesn't know are skipped by reads, search, GraphQL, the Kafka/CDC consumers, index restores and rollbacks; the rolled-back version never stores or indexes them, and the newer version's rows stay in place for when it returns. References to unknown entity types inside known aspects are left out when an aspect is read or indexed, wherever they sit in a list, a map or an optional field; an aspect whose required field references one is served unchanged when read. A write keeps the stored references it couldn't have seen, at their stored position, so writing back what was read changes nothing and a client can't delete them; a write that adds such a reference is rejected, as before. These kept references are counted in `unknown_references_kept`. Fields only the newer version understands are still dropped by any change saved during the rollback window; a patch, or an edit that writes back a stored aspect holding an enum value only the newer version defines, is rejected and the stored value stays, while a request that replaces the whole aspect replaces it ([#21569](https://github.com/datahub-project/datahub/pull/21569)). Adding a version to a version set whose versioning scheme only the newer version defines is rejected too, so that scheme isn't replaced. Invalid-enum consistency checks (including `assertion-invalid-type`, whose fix hard-deletes the assertion) don't report an aspect stamped with this schema version whose only invalid values are enum symbols or union members the newer version defines; rows stamped with an older version are still reported. API requests that name an unknown entity type or aspect return `400` instead of `500`; an OpenAPI delete of an unknown aspect returns `400` instead of a `200` that left the row in place. The Python REST emitter retries a `500` but not a `400`, so during a rolling forward upgrade a proposal for a new entity type that reaches a pod still on the old version is no longer retried onto an upgraded pod; re-send it once the upgrade completes. Skips are counted in the `unknown_to_registry_skipped` metric and logged at most once a minute per site and type. Alert on a rise in that metric outside a rollback: a plugin model whose entity types were registered earlier and that later fails to load is skipped this way instead of failing loudly. `unknown_to_registry_skipped`, `unknown_references_kept` and `invalid_mcl_skipped` are legacy counters, exported through JMX per class (for example `com.linkedin.metadata.entity.EntityUtils.unknown_to_registry_skipped`), not on the Prometheus endpoint. An MCL whose new value the newer version wrote, and that fails validation here, is dropped on its own and counted in `invalid_mcl_skipped`. An MCL whose new value is valid but whose previous value the newer version wrote is indexed from its new value, and counted in `mcl_previous_from_newer_version_omitted`: search writes the new value in full, and the graph diffs against that previous value without validating it. Any other invalid MCL fails indexing as before. In the Kafka batch MCP consumer, with entity and aspect tolerance on, a proposal whose entity urn can't be parsed fails on its own instead of failing its whole batch, so the other proposals in the poll are saved. The failure topic is keyed by that urn, so such a proposal can't be sent there: it is dropped, logged and counted in `mcp.batch.malformed_urn` (on the Prometheus endpoint). A proposal for an entity type or aspect this version doesn't know goes to the failure topic on its own; if that send fails, it is dropped, logged and counted in `mcp.batch.unknown_dropped`, and the rest of the poll is still saved. System-update steps that re-save stored rows leave rows the newer version wrote as they are and log a warning, instead of rewriting them at this version or failing: `MigrateAspects` leaves every such row; the criterion-filter step and the default global settings step leave those that fail validation here. If the criterion-filter step runs during a rollback, it re-saves a row the newer version wrote that passes validation here, and fields only the newer version added to that aspect are dropped, as with any change saved during the rollback window (references to unknown entity types are kept). It runs once per version, so after a rollback to a version that already ran it, it is skipped. A row or MCL counts as the newer version's when it carries a newer `schemaVersion`, references an entity type only the newer version registered, or fails validation only on enum values or union members this version doesn't define (adding those doesn't bump `schemaVersion`). Nothing changes for data the running version knows. The behavior is **off by default**. For a rollback, set `UNKNOWN_DATA_TOLERANCE_ENABLED=true` on the version being rolled back to (GMS, consumers and system update): it turns on both kinds of tolerance. Each kind can also be set on its own, and its own env var overrides `UNKNOWN_DATA_TOLERANCE_ENABLED` either way: `featureFlags.unknownEntityAspectToleranceEnabled` (env `UNKNOWN_ENTITY_ASPECT_TOLERANCE_ENABLED`) for entity types, aspects and references the registry doesn't know, and `featureFlags.unknownEnumToleranceEnabled` (env `UNKNOWN_ENUM_TOLERANCE_ENABLED`) for enum symbols and union members added to aspects the running version knows. If the newer version changed both kinds and only one is tolerated, the older version's system update fails on the other, as before, with one exception: a row stamped with a newer `schemaVersion` is treated as the newer version's under either kind, so it is left in place rather than failing. New optional fields need neither, except searchable ones in V3 indices: with entity and aspect tolerance off, the older version's system update re-applies mappings or reindexes for the newer version's extra fields, as before. With both off, every affected path behaves as before, where data the running version doesn't know fails the request, consumer batch or upgrade step. Even when entity and aspect tolerance is on, an unknown entity type is tolerated only if a newer version registered it (its `urn:li:entityType:datahub.<name>` row exists, written by that version's system update); any other unknown type, such as a typo, is rejected as before. An ingestion-run rollback that leaves rows of unknown entity types or aspects in place still marks the run rolled back, and reports how many in the response's `aspectsLeftInPlace`. **Action:** to roll back a zero-downtime upgrade, set `UNKNOWN_DATA_TOLERANCE_ENABLED=true` on the version being rolled back to; otherwise none.

- [#20530](https://github.com/datahub-project/datahub/pull/20530) **(Ingestion / dbt)** When several `run_results_paths` files contain a result for the same dbt test (for example a glob over archived runs, or `dbt build` followed by `dbt retry`), the dbt source now emits only the most recent result per test. Previously every result was re-emitted on each ingestion, in file order, so a test that failed yesterday and passed today produced an assertion "failed" notification immediately followed by a "passed" one on every run. Older failing results that are skipped this way are reported as a "Superseded dbt test failures not emitted" warning and counted in the `num_superseded_test_failures_not_emitted` report field. A failure that was never ingested before, because a newer result was already present by the time ingestion ran, is not recorded as an assertion run. **Action:** none. To keep emitting every result, for example to backfill assertion run history, set `only_emit_latest_test_result: false`.

- [#20462](https://github.com/datahub-project/datahub/pull/20462) **(Ingestion / Oracle)** Query usage from V$SQL (`include_query_usage`) now respects the recipe's `schema_pattern`, `table_pattern` and `view_pattern`, and attaches usage, operations and query subjects to the same dataset URNs the schema crawl emits. Previously usage could land on URNs the crawl never produced: with the default `add_database_name_to_urn: false`, and with `add_database_name_to_urn: true` plus `service_name` and no `urn_db_name`, it was written to three-part `<detected database>.schema.table` URNs that never matched the crawled two-part datasets. Those showed up as container-less datasets under a separate database group in browse, and tables outside the recipe filters received usage too. After upgrading, usage moves to the crawled datasets on the next run. **Action:** none for the fix itself. Only runs with one of the two configurations above left orphan three-part datasets behind; recipes that ran with `add_database_name_to_urn: true` and `database` or `urn_db_name` have legitimate three-part datasets and need no cleanup. The orphans are not removed automatically. To clean them up, list the matches first, for example `datahub delete --platform oracle --entity-type dataset --query '<detected database>.*' --dry-run`, and check that the match count and URNs are only the orphans before running the command without `--dry-run`: with Search V3 keyword reads, `--query` uses OR, fuzzy and infix matching and can select more entities than expected.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** Compound-grid dossier visualizations now resolve dataset lineage per column group, and visualization-local derived metrics appear as dataset fields tagged `Measure` and `Derived` (`extract_derived_metrics`, on by default). Report derived metrics and their formulas are read from the report definition. The opt-in `extract_metric_formula_lineage` emits field-to-field lineage between a metric and the fields its formula references.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** Report Services documents now record their datasets as `DashboardInfo.datasetEdges` by default (`emit_document_dataset_edges: true`). Dossiers are unchanged and stay governed by `emit_dashboard_dataset_edges` (default `false`). **Action:** set `emit_document_dataset_edges: false` to keep documents unlinked.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** New `folder_path_pattern` scopes dashboards, documents and reports by the folder path they are filed under; the default allows everything. `folder_pattern` is unchanged.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** The project-wide metric search now uses object type 4 (Metric). It previously searched type 7, which is the aggregate-metric type and returned no plain metrics.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** New `max_consecutive_execution_timeouts` (default `3`) stops executing dashboards and reports in a project after that many consecutive instance creations time out. The rest of the project is still ingested, without visualization runtime details or SQL-view lineage. Previously there was no limit. **Action:** set it to `0` to disable the limit.

[#19758](https://github.com/datahub-project/datahub/pull/19758) **(Ingestion / MicroStrategy)** The `microstrategy` extra now installs the SQL parsing dependencies, and ingestion fails at startup with a configuration error if they are missing while SQL lineage is enabled. Previously every SQL view failed to parse, each with its own warning, and lineage was emitted empty.

### Environment Variables

- `ELASTICSEARCH_ENTITY_INDEX_V3_CUTOVER_ACKNOWLEDGED` (default `false`) — One-start statement that this install already reads Search V3, so startup does not move reads back to V2. Do not derive it from a chart's search mode. Later starts trust the retired stamp even if the flag stays set. The V2 indices are stamped retired when every paired V3 index exists, is not marked incomplete, and at least one holds a document of its entity type. A type whose V2 index has no documents is unused and does not have to. A type whose V2 index has documents and whose V3 index has none stays on V2. See [Moving search to V3](upgrading-datahub.md#installs-that-already-read-search-v3).

- `GRAPHQL_QUERY_MAX_SIBLING_GROUP_URNS` (default `0`) — Max datasets one `siblingGroups` request may ask for; `0` keeps the query off. Raising it enables the search "Show siblings" view and the full "Composed of" list. See Other Notable Changes.

- `MCP_SERVER_ENABLED` (GMS, `true`) — Enables DataHub's built-in MCP server, the MCP settings page and the Connect AI Tools home page module. Set it to `false` to disable them.

- `DATAHUB_AI_SERVICE_URL` (frontend, unset by default) — Where the frontend proxies `/mcp`; `/mcp` returns 404 while unset. `DATAHUB_AI_PROXY_TIMEOUT_SECONDS`, `DATAHUB_AI_PROXY_STREAM_IDLE_TIMEOUT_SECONDS` (both `600`) and `DATAHUB_AI_PROXY_MAX_IN_FLIGHT` (`128`) bound that proxy.

- `datahub-ai-service`: `DATAHUB_GMS_URL` (required), `DATAHUB_AI_AUTH_MODE` (`auto`; `required` serves `/mcp` only while GMS authentication is on), `DATAHUB_AI_MCP_RESPONSE_MODE` (`sse` or `json`), `DATAHUB_AI_ALLOWED_HOSTS`, `DATAHUB_AI_ALLOWED_ORIGINS`, `DATAHUB_AI_TRUSTED_PROXIES`, `DATAHUB_AI_USAGE_EVENTS_ENABLED`, `DATAHUB_AI_METRICS_ENABLED`, `TOOLS_IS_MUTATION_ENABLED` (`true`) and the per-tool switches. The service refuses to start when `DATAHUB_GMS_TOKEN` is set. See the [MCP Server guide](../features/feature-guides/mcp.md#self-hosted-mcp-server-usage).

## v1.9.0

Requirements:

- CLI / Python SDK: 1.7.0.19
- Helm Chart: 1.1.10

### Breaking Changes

- [#20364](https://github.com/datahub-project/datahub/pull/20364) **(Authorization)** Changing an entity's platform instance now requires rights on both the current and the new instance. A non-system writer that updates `dataPlatformInstance` to a different instance must be allowed Edit Entity on the entity with its current instance and with the proposed one, the same way moving an entity between domains is checked. Setting an instance on an entity that has none, including when creating it, is checked against the new instance only (Create Entity or Edit Entity); removing the instance needs rights on the current instance only. Writes that keep the instance unchanged, and system actors, are unaffected. **Action:** writers whose policies are scoped by platform instance need a grant covering both the current and the new instance to move an entity, and a grant on the instance they assign when creating entities or setting a first instance. Set `MCP_VALIDATION_DATA_PLATFORM_INSTANCE_WRITE=false` to turn the instance check off.

- [#20899](https://github.com/datahub-project/datahub/pull/20899) **(GMS / Authorization / Assertions)** The APIs (OpenAPI, Rest.li and ingestion) now apply the UI's asset-level assertion permissions to creating, moving, deleting and soft deleting assertions and to reporting their results. **Action:** give service accounts and ingestion tokens that create, move or delete assertions, or report their results (for example dbt or Great Expectations), **Edit Assertions** or **Edit Entity** on the assets those assertions check. **Edit Entity** on the assertion alone is no longer enough for these writes. Unlike the UI, it still covers API edits that keep an assertion on the same asset, so existing integrations that update definitions keep working. Moving an assertion needs the privilege on both the old and the new asset. Reporting a run result needs **Edit Assertions** or **Edit Entity** on the asset the result names and on the assets the assertion checks. A result for an assertion that is not defined yet also needs **Edit Entity** on the assertion itself, as before. Soft deleting or restoring an assertion (including the stale entity removal of stateful ingestion), deleting its run history and writing its run summary need the privilege on the assets it checks. Run results and run summaries dated more than 5 minutes ahead of the server clock are rejected; set `MCP_VALIDATION_ASSERTION_MAX_FUTURE_SKEW_SECONDS` to allow more. In return, anyone with **Edit Assertions** on an asset, including the default Editors policy, can now manage its assertions through the APIs, not only in the UI. Writes by DataHub's own system account are not affected. A token with only **Edit Assertions** on the assets can still fail on writes that reach an assertion before its definition is stored, such as the platform instance dbt sends or the status ingestion adds, and those failures can fail the rest of the batch; give such tokens **Edit Entity** on assertions as well. Side effects: an ingestion rollback run by a user without these privileges can stop partway, after removing some of the run's metadata; and hard deleting a dataset leaves in place any assertion on it that also checks another asset the deleting user cannot edit assertions on. More generally, when deleting an entity cleans up references to it from other entities of any type, a change there that the user is not allowed to make is now skipped instead of stopping the cleanup: it is reported only in the GMS logs and the `datahub.cascade.errors` metric, and a synchronous hard delete no longer returns an error for it (except a form delete with `RELIABLE_HARD_DELETE_ENABLED` on: see [Hard delete: deleting a form can fail on assets that keep it](#hard-delete-deleting-a-form-can-fail-on-assets-that-keep-it-22465)). **Assertions** is now listed in the policy builder's **Resource Type** dropdown. To turn off the asset checks for callers that have privileges on the assertion itself, and the timestamp check, set `MCP_VALIDATION_ASSERTION_AUTHORIZATION=false`; the rules for deleting run history and for results on assertions that are not defined yet stay on.

- #21125: **(Ingestion / datahub-documents)** To guard against a denial of service in the Python-Markdown library (CVE-2019-25781), the `datahub-documents` source no longer parses Markdown link and image syntax in Document text. Text such as `[docs](https://example.com)` is now kept as literal text when documents are chunked and embedded for semantic search. Separately, a document that takes more than `partition_timeout_seconds` (default 30) of CPU time to partition is skipped, counted as `num_documents_partition_timeout` in the ingestion report, and retried only when its content changes. Its existing embeddings are removed and its `semanticContent` is marked with skip reason `PARTITION_TIMEOUT`, so search no longer matches text it no longer has. Documents already embedded are not re-embedded by the upgrade, so they keep link syntax removed until they are edited. Link parsing returns once a fixed Python-Markdown release is available. **Action:** none. Set `partition_timeout_seconds: 0` to turn off the time limit. Run the source once with `incremental.force_reprocess: true` to retry documents that timed out after raising the limit, or to rebuild every document in the new format.

- [#20939](https://github.com/datahub-project/datahub/pull/20939) **(GMS / Authorization)** Creating or updating an ingestion source that has a schedule through the OpenAPI or Rest.li APIs now also requires permission to execute it (**Execute Entity** on the source, or **Manage Ingestion**), because the scheduler runs scheduled sources. This includes edits to a source that is already scheduled. Edits that leave no schedule, and deleting a source, still need only Edit Entity or Delete Entity. GraphQL already required Manage Ingestion and is unchanged. Existing schedules keep running. **Action:** grant Execute Entity on ingestion sources to any user or group that maintains scheduled sources through the API with Edit Entity alone.

- **(Authorization / Invite tokens)** Creating, reading, or refreshing an invite link that assigns a role now requires both **Manage User Credentials** and **Manage Policies**, on GraphQL and on any OpenAPI, Rest.li, or `patchEntity` write that adds or changes `inviteToken.role`. A link with no role still requires only **Manage User Credentials**. The default Admin role already has both privileges, so Admin invites are unchanged. A custom policy that grants Manage User Credentials without Manage Policies can still invite users, and the role picker is hidden for that operator. Invite links that already carry a role stay redeemable until they are regenerated, including a link minted before this change by a credentials-only user. **Action:** grant both privileges to any principal that should invite users into a role, and regenerate existing role-scoped invite links after upgrading.

- [#20751](https://github.com/datahub-project/datahub/pull/20751) **(Ingestion / UI-managed ingestion)** The ingestion executor now rejects `extra_pip_requirements` entries that are not a single package specification: entries that start with a pip option such as `--index-url`, `--extra-index-url`, `--find-links`, `-r` or `-e`, options after the package such as `--hash`, and entries containing a line break. Such an entry used to be written into the run's requirements file as-is, where it could redirect every install to another package index or read files on the executor. The run now fails before anything is installed and names the entry. Plugin names (`extra_pip_plugins` and the recipe's `source.type`) may only contain letters, digits, `.`, `-` and `_`, and a recipe's extra environment variables are no longer applied to the package install step at all (they still apply to the ingestion run), so they cannot change where uv reads its configuration or which package index it uses; names starting with `UV_` or `PIP_` are rejected outright. Two new executor environment variables let operators restrict the feature: `INGESTION_EXTRA_PIP_REQUIREMENTS_ENABLED=false` rejects any `extra_pip_requirements`, and `INGESTION_EXTRA_PIP_REQUIREMENTS_ALLOWLIST` limits it to listed packages; both are off by default. See [Ingestion executor security and hardening](../docker/ingestion-executor-security.md). **Action:** if a recipe used an index option in `extra_pip_requirements` or a `UV_*` / `PIP_*` extra environment variable, remove it and set `UV_INDEX_URL` / `UV_EXTRA_INDEX_URL` on the executor instead. If a recipe relied on an extra environment variable during the install step, such as `SSL_CERT_FILE` for a private index, set it on the executor as well.

- **(GMS / Hazelcast)** The embedded Hazelcast member now only Java-deserializes allow-listed classes from its peers: JDK types, `com.hazelcast.*`, DataHub's own types under `com.linkedin.metadata.*`, `org.javatuples.*` (search cache keys) and the bucket4j rate-limit entry processors. Before, a member deserialized any `Serializable` class on the classpath, so anything that could reach the cluster port (5701 by default) could trigger the `readObject` of any library, including Guava copies bundled inside other jars. Guava classes (`com.google.common.*` and the copies bundled in graphql-java and Iceberg) are always rejected. Search cache keys now store their entity-type and facet lists as plain JDK lists. During a rolling upgrade, an upgraded pod may be unable to read search cache keys that older pods wrote with other list types. Search cache eviction skips those keys and logs a warning with the count, and the entries expire with the cache TTL (`CACHE_TTL_SECONDS`, 10 minutes by default). **Action:** none for a standard deployment. If an extension stores its own `Serializable` types in Hazelcast, rejected values fail with a `HazelcastSerializationException` ("Resolving class ... is not allowed"). Allow them with `SEARCH_SERVICE_HAZELCAST_SERIALIZATION_ALLOWED_CLASSES` or `SEARCH_SERVICE_HAZELCAST_SERIALIZATION_ALLOWED_PACKAGE_PREFIXES` (comma-separated), or register a Spring bean that implements `com.linkedin.metadata.config.hazelcast.HazelcastSerializationAllowListContributor`.

- **(Ingestion / SDK) `DATAHUB_SYSTEM_CLIENT_ID` / `DATAHUB_SYSTEM_CLIENT_SECRET` are only sent to the env-configured server.** A DataHub client created without a token (REST emitter, `DataHubGraph`, `datahub-rest` sink) used to attach these credentials whatever server it pointed at. It now attaches them only when the server matches `DATAHUB_GMS_URL` (or `DATAHUB_GMS_HOST`/`DATAHUB_GMS_PORT`/`DATAHUB_GMS_PROTOCOL`), the same rule already used for env-configured OAuth. Otherwise it connects without credentials and logs a warning. Hosts are compared as written, so `http://localhost:8080` and `http://127.0.0.1:8080` do not match, and a client whose server comes from `~/.datahubenv` while the system credentials are only in the environment now connects without them. UI-managed ingestion also refuses to start a run whose recipe points a DataHub client at a different server without its own token, references these credential or `DATAHUB_AUTH_*` variables (directly or through `${!NAME}` indirection), or overrides `DATAHUB_GMS_*`, `DATAHUB_SYSTEM_CLIENT_*`, `DATAHUB_AUTH_*` or proxy variables in its extra environment variables. **Action:** if you rely on system credentials, set `DATAHUB_GMS_URL` to the server they are for. To send metadata to a different DataHub server, give that sink or client its own token.

- [#19830](https://github.com/datahub-project/datahub/pull/19830) **(Ingestion / Monte Carlo)** **TABLE monitors that already had one assertion** in DataHub under the prior connector—typically TABLE monitors whose scope was a fixed list of tables (for example FULL_TABLE_ID filters) and that emitted a single monitor-level assertion on the first resolved table—now emit **one assertion per covered table** with a **stable per-table URN**. The first run after upgrading creates assertions on those new URNs. If you use stateful ingestion, assertions on the old URNs are soft-deleted once a healthy run finishes; alert and run history already stored on the old URNs stays on those URNs and is not copied to the new ones. **Pattern-scoped TABLE monitors** (tags, schemas, or other selection filters where getMonitors returned no entity list and the connector previously ingested nothing) are **newly covered** in this release with per-table URNs; that is new metadata, not a migration from an existing assertion URN. Custom SQL rules and single-table TABLE monitors are unchanged. **Action:** run ingestion again after upgrading; if you attached owners, tags, or documentation to the old assertion URNs, re-apply them on the new URNs if you still need them.

- **(GraphQL / Lifecycle stages)** `setLifecycleStage` now requires the new **Edit Lifecycle Stage** privilege (`EDIT_ENTITY_LIFECYCLE_STAGE`) or Edit Entity on the target. The default Admin, Editor, and asset-owner policies include it. It also rejects a stage that doesn't apply to the entity type, a stage with `userAssignable=false`, the `DRAFT` stage on a document (reserved for internal document working copies), or a move that the destination stage's `allowedPreviousStages` excludes, and returns a `BAD_REQUEST` error. Previously the write succeeded, and a disallowed move silently kept the old stage. **Action:** grant Edit Lifecycle Stage to any custom role that sets lifecycle stages, and handle the error in clients that relied on the silent no-op.

- **(GMS / Search V3 keyword scores)** Shipped keyword templates combine function scores with `score_mode` `multiply`. A matching weight now scales the text score. `avg` had been cancelling a pure weight, so a deprecated asset did not take its declared `0.5`. A materialized view is no longer downranked: `viewProperties.materialized` stays searchable and no longer carries `weightsPerFieldValue` `0.5`. `ViewProperties` is schema version 2. **Action:** none for storage, and none while Search V3 template reads are off. With template reads on, the next query uses the new ranking. No reindex is required.

- #20643 **(Ingestion / SAP Datasphere)** Lineage to the time and currency conversion objects that SAP Datasphere creates inside a space (`SAP.TIME.*`, `SAP.CURRENCY.*`) now points at the dataset in that space, for example `my_space.sap.time.m_time_dimension`. Previously it pointed at a dataset with no space prefix that is never ingested, so the lineage did not connect. **Action:** none for lineage; the next ingestion run replaces the old edges. If earlier runs left space-less `sap.time.*` or `sap.currency.*` placeholder datasets in DataHub, they are not removed automatically and can be deleted with `datahub delete`.

- [#20623](https://github.com/datahub-project/datahub/pull/20623) **(GMS / Conditional writes on generic patches)** A PATCH applied as a generic JSON patch (`forceGenericPatch`, or `arrayPrimaryKeys`) now honors the request's conditional-write headers (`If-Version-Match`, `If-Modified-Since`, `If-Unmodified-Since`) and keeps the request's system metadata (run id, properties), as template patches and upserts already did. Before, these headers were silently ignored for generic patches, so a stale `If-Version-Match` still wrote, and the write was recorded without the client's run id. Since [#17077](https://github.com/datahub-project/datahub/pull/17077) the Python SDK sends tag, glossary term, owner, domain, structured property and documentation patches this way, so rolling back an ingestion run skipped those changes. Rollback now reverts them along with the rest of the run. **Action:** none for clients that send correct versions. A client that sends a conditional header with a generic patch and relied on it being ignored now gets a precondition failure when the condition does not hold.

- **(GMS / Search V3 query by default)** An unset `v3.queryByDefault` leaves a field out of an unqualified Search V3 query. The shipped model sets that flag true on the fields the unqualified query already reads, so that query is unchanged and no reindex is required. Search V2 still uses the top-level `queryByDefault`. **Action:** a custom `@Searchable` that omitted `v3.queryByDefault` and relied on the Search V2 default no longer matches in Search V3 until it sets `"v3": { "queryByDefault": true }`.

- **(GMS / Search V3 default query)** An unqualified Search V3 query reads `name`, `qualifiedName`, `description`, `tags`, `glossaryTerms`, and `other`. Reference fields such as platform, platform instance, container, domains, data product, and applications stay exact filters and copy their names into `other`. A dataset key name is indexed in `name` with the display name. **Action:** none if Search V3 write was never turned on. Otherwise rebuild the V3 indexes with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` on the next system update. See [Search and Graph Reindexing](./restore-indices.md).

- **(GMS / Search V3 embeddings)** The Search V3 mapping is shared, so when semantic search is enabled for any entity the vector field is on every V3 index, including entities that do not store vectors. OpenSearch creates each of those indexes with `index.knn: true`. Elasticsearch uses field-level `dense_vector` and does not set `index.knn`. An existing OpenSearch V3 index created without `index.knn` cannot gain the vector field in place. **Action:** none for a new deploy, and none on Elasticsearch. On OpenSearch, if any V3 index already exists without `index.knn`, set `ELASTICSEARCH_INDEX_BUILDER_SETTINGS_REINDEX=true` and run system-update, or recreate the V3 indexes.

- **(GMS / Search V3 aspect copies)** A searchable non-object field now stores its `_aspects.<aspect>.<field>` copy with `index` and `doc_values` false. A field whose `v3.searchLabel` is a different name is no longer projected to the document root under its own name: chart `title` labeled `name` leaves root `title` unmapped, and the aspect copy feeds `name`. Filters, facets, and sorts use the label, or the document-root field when the field has no label or the label is its own name. A filter aimed at the aspect path, or at the old source root such as `title`, no longer matches after the rebuild. `v3.source.index` and `v3.source.docValues` turn either capability back on for the aspect copy. Object fields stay under `_aspects` and keep their index. A parsed URN name such as `<field>__urn_name` stays indexed. Per-aspect system metadata timestamps and actors (`_aspects.<aspect>._systemMetadata.lastObserved`, `aspectCreated.time`, `aspectModified.time`, `aspectCreated.actor`, `aspectModified.actor`, and both `impersonator` fields) stay indexed. The timestamps and actors still copy into the root `_system` object. An existing V3 index cannot take the mapping change in place. **Action:** none if Search V3 write was never turned on. Otherwise rebuild the V3 indexes with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` on the next system update. See [Search and Graph Reindexing](./restore-indices.md).

- **(GMS / Search V3 templates)** The lineage and browse search templates and surfaces are gone. Lineage search uses the same seeds as entity search. Browse text uses the `search` router. `SEARCH_V3_TEMPLATES_ROLLOUT_SEARCH_ENTITIES_LINEAGE`, `SEARCH_V3_TEMPLATES_ROLLOUT_SEARCH_ENTITIES_LINEAGE_PERCENT`, `SEARCH_V3_TEMPLATES_ROLLOUT_SCROLL_ENTITIES_LINEAGE`, `SEARCH_V3_TEMPLATES_ROLLOUT_SCROLL_ENTITIES_LINEAGE_PERCENT`, `SEARCH_V3_TEMPLATES_ROLLOUT_BROWSE_ENTITIES`, and `SEARCH_V3_TEMPLATES_ROLLOUT_BROWSE_ENTITIES_PERCENT` are no longer read. **Action:** remove those environment variables. Copies of the old templates already stored from an earlier bootstrap are unused.

- **(GMS / Search V3 templates)** With template reads on (`SEARCH_V3_TEMPLATES_ENABLED=true` and Search V3 keyword reads on), a request `fieldConfiguration` and a matching custom-search `queryConfigurations` entry are ignored. Each one that would have applied is logged and counted. Template field settings stay authoritative. **Action:** none until those flags are on.

- [#20284](https://github.com/datahub-project/datahub/pull/20284) **(Ingestion / Airflow plugin)** Three changes to the datasets the plugin records. Lineage recorded under the old URNs stays on the old datasets.

  - **Object-storage URNs from OpenLineage.** Object-storage paths now get the same URN as DataHub's S3, GCS and Azure Blob Storage sources and the Spark agent. The plugin used to take the OpenLineage scheme as the platform and drop the bucket, so `gs://my-bucket` plus `path/file` became `urn:li:dataset:(urn:li:dataPlatform:gs,path/file,PROD)`, which never merged with the ingested `gcs` dataset and collided across buckets. It is now `urn:li:dataset:(urn:li:dataPlatform:gcs,my-bucket/path/file,PROD)`. `s3a`/`s3n` map to `s3` and `abfs`/`abfss`/`wasb`/`wasbs` to `abs`; `dbfs` and `file` URIs keep their scheme as the platform with the full path as the name.
    - **Action:** none if you want task lineage to join your ingested storage datasets. Once DAGs have re-run, soft-delete the old `gs`, `s3a`, `s3n`, `abfs`, `abfss`, `wasb` and `wasbs` datasets and the bucket-less `s3` and `gcs` ones. To keep the old URNs, set `normalize_object_storage_urns = false` in the `[datahub]` section of `airflow.cfg`.
  - **Airflow Asset URNs.** Assets on `abfs://` and `abfss://` move from the unregistered `adls` platform to `abs`, and Assets with a `file:///` URI keep the leading slash (`/tmp/x` instead of `tmp/x`). `normalize_object_storage_urns` does not cover Assets; these changes always apply.
    - **Action:** once DAGs have re-run, soft-delete the old `adls` datasets.
  - **Datasets that never connect tasks are skipped.** These are `file` datasets that operators report through OpenLineage (worker scratch paths such as `/tmp/tmpab12/out.csv`) and BigQuery tables in hidden datasets whose names start with `_` (anonymous query results, scripts, sessions). Files you declare as Airflow Assets or manual inlets/outlets are still recorded.
    - **Action:** to keep recording them, set `capture_ol_file_datasets = true` or `capture_bigquery_temp_datasets = true`. Datasets of either kind that earlier runs created stay in DataHub; soft-delete them once DAGs have re-run. `datahub delete --platform file --dry-run` lists the `file` candidates; leave out any files you declare as Airflow Assets.

- **(GMS / Search V3 entity names and descriptions)** Entity Type, Data Type, Data Platform, and Slack user display names now index into the shared `name` field at weight 10. Descriptions on Entity Type, Data Type, Structured Property, View, Form, Lifecycle Stage Type, Ownership Type, Query, Role, ML Primary Key, Secret, Access Token, and Post now index into the shared `description` field; editable ML Primary Key descriptions feed that same field. The new description fields publish `hasDescription`. Nested helper text such as form-prompt and structured-property-value descriptions remains unindexed. Search V2 also starts reading these newly annotated fields in an unqualified search, along with Entity Type, Data Type, and Structured Property qualified names and the Schema Field name. **Action:** none if Search V3 write was never turned on. Otherwise rebuild the V3 indexes with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` on the next system update. See [Search and Graph Reindexing](./restore-indices.md).

- **(GMS / Search V3 field degree)** A value copied from a child or related record can index as its own Search V3 field. `v3.degree` is the distance from the entity: degree 0 keeps the label (`tags`, `glossaryTerms`), and degree 1 is `tags_1` and `glossaryTerms_1`. A URN label keeps the full URN in a sibling: degree 0 is `tags_urn`, and degree 1 is `tags_1_urn` (not `tags_urn_1`). The degree is set where the shared aspect is used. `v3.boostScore` is that field's Search V3 weight. Dataset tags and glossary terms stay at 0.5. Column tags and glossary terms, including edited schema metadata and API signature fields, index at 0.25. A dataset's own description stays on `description`. A schema field description, including an edited column description, indexes as `description_1` at 0.5. A V3 filter or full-text match on `tags`, `glossaryTerms`, or `description` no longer matches the column copy. `hasDescription`, `hasTags`, and `hasGlossaryTerms` stay the entity's own presence flags. A schema field path or label indexes as `name_1` at weight 1, so `columns` is no longer a shared field. A V3 match on `name` does not match a column, parameter, or input-field name. Column fields (`name_1`, `description_1`, `tags_1`, `glossaryTerms_1`) are not in an unqualified Search V3 query, because they set `v3.queryByDefault` false. An explicit filter on `fieldPaths`, `fieldDescriptions`, `fieldTags`, `fieldGlossaryTerms`, `fieldLabels`, or the edited equivalents still matches. Search V2 default search keeps reading those column fields. A business attribute's own description, tags, and glossary terms stay in the default search. A schema field sets `hasDescription_1`, `hasTags_1`, and `hasGlossaryTerms_1`. V2 field names (`fieldTags`, `editedFieldTags`, and the glossary equivalents) and V2 scores are unchanged. **Action:** none if Search V3 write was never turned on. Otherwise rebuild the V3 indexes with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` on the next system update. See [Search and Graph Reindexing](./restore-indices.md).

- **(GMS / Search V3 URN indexing)** Search V3 stores two keywords for a URN. Filters, facets, sorts, and ranges read the full URN keyword. Full text and its exact-match boost read the parsed name. A simple URN contributes its id (`urn:li:tag:Confidential` matches `Confidential`), a dataset URN contributes its name without platform or fabric, and a schema-field URN contributes its field path without the parent dataset or `[version]` / `[type]` annotations. An annotated URN projects the parsed name to `_aspects.<aspect>.<field>__urn_name` (lowercase, ASCII-folded). Every URN root keeps the parsed name on `<field>` and the complete URN on `<field>_urn`. `<field>_urn.lowercase` is that complete URN through `keyword_normalizer`. A tag filter matches `urn:li:tag:Confidential` on `tags_urn` and full text matches `Confidential` on `tags`. `owners` is the same parsed keyword and has no `text` or `stemmed`, because owners are excluded from full text. A schema field's parent has no label, so its parsed dataset name is `parent`. The document URN stays the exact keyword `urn`, with `urn.lowercase` for a case-insensitive match. The parsed identity is the root field `urn_name`, kept in its original case, with `urn_name.lowercase` for a case-insensitive match. `urn_name` is not included in full text. A URN structured property keeps the complete URN on `structuredProperties.<field>`, with `structuredProperties.<field>.lowercase` for a case-insensitive match. The parsed name is `structuredProperties.<field>__urn_name`, in its original case, with `__urn_name.lowercase` for a case-insensitive match. With `searchConfiguration`, that sibling also has `text` and `stemmed`. `copyTo` copies the parsed name and `copyUrnTo` copies the complete URN. A destination named in both lists receives both values. Dataset `id` keeps its own full-text mapping, while schema field paths and labels use the degree-specific `name_1` mapping. An existing V3 index cannot take the mapping change (a URN such as `tags` is the parsed name, `tags_urn` is the complete URN with a `lowercase` subfield, the document `urn` no longer copies into `other`) or the new projected values in place. **Action:** none if Search V3 write was never turned on. Otherwise rebuild the V3 indices and restore documents before turning V3 reads on, the same system-update run as the Search V3 index mappings note below (`ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`, then RestoreIndices).

- **(GMS / Search V3 system metadata)** Cross-aspect system metadata on Search V3 (`*index_v3`) moves out of `_search._system_*` to a root `_system` object: `_system.created.time`, `_system.created.actor`, `_system.modified.time`, `_system.modified.actor`, `_system.lastObserved`, `_system.runId`, and `_system.lastRunId`. Per-aspect `_systemMetadata` is unchanged. Shared search labels are root fields (`name`, `name_1`, `qualifiedName`, `description`, `other`, and other degree-specific labels), not `_search.*`. This is not the root `runId`, `systemCreated`, or `systemIndexModified` fields. An existing V3 index cannot take the new object, the removed `_search` fields, or the changed `copy_to` in place. Until it is rebuilt, the search engine rejects writes to it. **Action:** none if Search V3 write (`ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED`) was never turned on. Otherwise run system-update once with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` to rebuild the V3 indices, then run RestoreIndices before turning V3 reads on (`ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED`, `ELASTICSEARCH_ENTITY_INDEX_V3_SEMANTIC_READ_ENABLED`). If `ELASTICSEARCH_ENTITY_INDEX_V3_MAPPING_CONFIG` points at your own copy of the V3 mapping file, remove `_search` and add the root `_system` object and the shared label fields before that run. See [Search and Graph Reindexing](./restore-indices.md).

- **(GMS / Search V3 structured property search)** Search V3 no longer copies structured property values into `_search.structuredProperties`. A `string` or `rich_text` property is full-text indexed only when its definition has a `searchConfiguration`. A `urn` property with that configuration keeps the exact URN on `structuredProperties.<field>` (with `.lowercase`) and indexes the parsed name on `structuredProperties.<field>__urn_name` (original case, with `.lowercase`, plus `text` and `stemmed`). A `urn` property without that configuration keeps both exact keywords and their `.lowercase` subfields and has no analyzed subfields. `queryByDefault` controls whether an unqualified search includes it. `boostScore` is the weight of its `.text` subfield (0.8 when unset) and `subfieldBoostScores.stemmed` is the weight of `.stemmed` (half of `.text` when unset). `copyTo` optionally names shared fields (`name`, `qualifiedName`, `description`, `name_1`, `other`) or a root field that feeds one. `copyTo` copies the parsed name for a URN property, and `copyUrnTo` copies the complete URN. A destination named in both lists receives both values. Each copied value lands in that shared field, so a name query can match a business name, and the stored name is unchanged. Unset copies nowhere. `excludeFromFullTextSearch` still applies to Search V2 and V2.5 and is ignored by Search V3. Properties that previously matched because every eligible value was copied in stop matching until their definitions set `searchConfiguration`, and `queryByDefault: true` for an unqualified search. **Action:** set that configuration on the properties that should be searchable. Removing the old `copy_to`, adding or changing `copyTo` or `copyUrnTo`, changing a URN property to `__urn_name` with `.lowercase`, or gaining `text` and `stemmed` subfields, is a structured-property mapping mismatch, so `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE` plus `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX` rebuilds the affected indices and fills the opted-in subfields. Rebuilding does not restore full-text search for properties that have no `searchConfiguration`. This supersedes the Search V3 structured property note later in this section.

- [#20476](https://github.com/datahub-project/datahub/pull/20476) **(GMS / Search V3 autocomplete)** With Search V3 keyword reads on (`ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED=true`, or the V2 indices turned off), autocomplete answers the search bar typeahead, GraphQL autocomplete, and `POST /entities?action=autocomplete` from `urn:li:searchTemplate:autocomplete`. That template is one `match_phrase_prefix` on `name.text` (or the caller's field) using the `partial` analyzer, so a one- or two-character prefix is kept and expansions stay capped. The request applies the caller's filters, skips aggregations, and does not count total hits. A blank query returns no suggestions. This request does not follow the search-template rollout, so it still runs when `SEARCH_V3_TEMPLATES_ENABLED` is off. V2 keyword reads still use the ngram autocomplete query. Search V3 does not map `_search.autocomplete`, and `enableAutocomplete` does not choose the field. **Action:** none. An index that already mapped `_search.autocomplete` picks up the removal only by rebuilding, the same system-update run as the Search V3 index mappings note below (`ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`).

- [#20468](https://github.com/datahub-project/datahub/pull/20468) **(Authorization / Invite tokens)** Invite token entities (`inviteToken`) now require the **Manage User Credentials** platform privilege to create, read, update or delete through the OpenAPI, Rest.li and GraphQL `patchEntity` entity APIs, matching the existing GraphQL invite token endpoints. Generic entity privileges such as **Edit Entity** no longer grant this access. Invite tokens redeemed through `acceptRole` and `/auth/signUp` are now also checked against their stored encrypted value. Tokens encrypted with the legacy v1 algorithm keep working with the default `SECRET_SERVICE_V1_ALGORITHM_ENABLED=true`, and are rejected when it is set to `false`. **Action:** grant **Manage User Credentials** to any principal that manages invite tokens through the entity APIs. If you have set `SECRET_SERVICE_V1_ALGORITHM_ENABLED=false` and existing invite links stop working, regenerate them with **Invite Users** under **Settings > Users & Groups**.

- [#20460](https://github.com/datahub-project/datahub/pull/20460) **(Search)** Data process instance `created` and incident `startedAt` are dates in search. They were numbers holding epoch milliseconds. Saved filters or sorts that compared those fields as numbers need a date comparison after the next reindex. On Search V3, incident `startedAt` copies into `sourceCreatedAt`. Incident `created` stays a date on Search V2, where it was an epoch count, and Search V3 does not index it. Chart and dashboard creation times and ML model and model group times are newly searchable. Fields that share a search label use one existence boolean: description is `hasDescription` (assertions previously used `hasAssertionDescription`), tags are `hasTags`, and glossary terms are `hasGlossaryTerms`, including schema fields. The stored aspect JSON is unchanged. **Action:** reindex after upgrade if you filter or sort on those fields, or filter on assertion description, tag, or glossary-term presence. Aspects whose search mapping changed have a new `schemaVersion`: `chartInfo`, `dashboardInfo`, `dataProcessInstanceProperties`, `incidentInfo`, `mlModelProperties`, `mlModelGroupProperties`, `assertionInfo`, and `apiSignature`.

- [#20352](https://github.com/datahub-project/datahub/pull/20352) **(GMS / Entity versioning writes)** Writing the `versionProperties` aspect (OpenAPI, Rest.li, ingestion MCPs, and the `linkAssetVersion` GraphQL mutation) now requires **Edit Entity** on the referenced version set when the write links the entity into that version set, creates it, or changes its latest version, matching what `linkAssetVersion` already required. When the written entity supersedes the current latest version, **Edit Entity** on that previous latest version is also required, because it is updated to no longer be the latest. This is enforced at the aspect layer by `VersionPropertiesAuthorizationValidator`. Previously ingest-time authorization covered only the entity being written, while the resulting version set update and previous-latest update ran unchecked. Re-ingesting an unchanged link that does not change the latest version needs no extra privileges, and system writes are exempt. **Action:** grant any non-admin automation that writes `versionProperties` **Edit Entity** on the version sets it writes to, and on the current latest version of any version set where it publishes a newer version. Toggle via `metadataChangeProposal.validation.aspectAuthorization.versionProperties.enabled` (default `true`).

- [#20343](https://github.com/datahub-project/datahub/pull/20343) **(Ingestion / dbt)** dbt source freshness assertions now attach to the warehouse dataset named with `target_platform_instance`. Previously that dataset was named with the dbt `platform_instance` (unset by default), so whenever the two values differed, including when only one of them was set, the assertion attached to a warehouse dataset that does not exist. The assertions keep their urns and run history; only the dataset they attach to changes. Run events recorded before the upgrade still name the old dataset, but no longer count toward any dataset's health. **Action:** none. After the next ingestion run, freshness assertions and their health appear on the real warehouse table; no cleanup is needed.

- [#20368](https://github.com/datahub-project/datahub/pull/20368) **(Authorization)** Moving an entity between domains is now actually checked against the new domain. A non-system writer that changes the `domains` of an entity that already has domains must be allowed to edit it in both its current and its proposed domains; this includes clearing them, so a writer scoped only to the current domain can no longer remove an entity's domains. Assigning an entity its first domains is still checked against the proposed domains only. Previously an authorization result cached earlier in the same request could answer the check for the proposed domains, so a writer with domain-scoped rights could move an entity into a domain it cannot edit. Writers who can edit entities in both domains, writers with grants that are not domain-scoped, and system actors are unaffected. **Action:** domain-scoped writers who move entities between domains, or clear an entity's domains, need edit rights covering the result.

- [#20335](https://github.com/datahub-project/datahub/pull/20335) **(GMS / Ingestion rollback)** A hard rollback of an ingestion run (the UI Rollback button, or `datahub ingest rollback --nuke`) no longer deletes an entity the run created when something else has written to that entity since: another ingestion run, or an edit such as a tag, owner or description. The run's own aspects are still rolled back, and the entity stays with what others wrote. Before, the whole entity was deleted, including those later writes. Kept entities are listed as unsafe entities in the rollback response. The CLI's `--nuke` warning still reports the other runs' aspects on those entities as deleted, but they are kept. **Action:** none. To remove such an entity completely, delete it explicitly.

- [#20382](https://github.com/datahub-project/datahub/pull/20382) **(Ingestion / Airflow plugin)** `acryl-datahub` now requires `click>=8.3.3` and `anyio>=4.14.2`. An install that also passes Apache Airflow's published constraint file fails to resolve, because that file pins older releases of both. **Action:** rewrite those two lines before installing. See [Installing with Airflow constraints](../lineage/airflow.md#installing-with-airflow-constraints). Installs that do not use Airflow's constraint file are unchanged.

- [#19473](https://github.com/datahub-project/datahub/pull/19473) **(Ingestion / dbt)** `manifest_path` now treats `*`, `?`, `[` and `]` as glob characters. A single-project recipe whose path literally contains one of them changes behaviour after upgrading. For a local or object-store path the recipe runs in multi-project mode: its dbt platform instance becomes the manifest's project name, so its dbt URNs change. For an HTTP(S) URL, a glob character in the URL path (not the query string) is unsupported, so the run ingests no project and reports a failure. Rename such a path before upgrading; bracket escaping does not help, since an escaped path is still a glob. Other recipes are unaffected. Code that subclasses `DBTSourceBase` or calls dbt source internals must change:

  - The abstract `load_nodes()` is replaced by `load_projects()`, which yields one `DBTProject` (nodes, exposures, metrics and that project's platform instance) per dbt project. `load_exposures()` and `load_metrics()` are removed; return those on the `DBTProject` instead.
  - `DBTCoreSource.loadManifestAndCatalog()` and `DBTCoreSource.load_file_as_json()` are removed. Use `datahub.ingestion.source.dbt.dbt_artifacts.load_file_as_json`.
  - Report fields: `DBTSourceReport.catalog_generated_at` is removed (the timestamp is now per project); `duplicate_sources_dropped` and `duplicate_sources_references_updated` default to `0` instead of `None`; `DBTCoreReport.run_results_paths_expanded` is now a `LossyList` instead of an optional list.

  **Action:** a subclass that implemented `load_nodes()` should implement `load_projects()` and yield one `DBTProject`. The custom-properties mapping that `load_nodes()` returned as its second value goes in `DBTProject.artifact_props`.

- [#20349](https://github.com/datahub-project/datahub/pull/20349) **(Authorization)** The legacy Rest.li snapshot ingest endpoints (`/entities?action=ingest` and `/entities?action=batchIngest`) now require Edit Entity to update an entity that already exists, matching `ingestProposal`. Previously Create Entity alone was enough to overwrite an existing entity's aspects through these endpoints. Creating new entities with Create Entity is unchanged, and nothing changes when REST API authorization is disabled. **Action:** grant Edit Entity to any principal that uses the legacy snapshot endpoints with only Create Entity to update existing entities.

- **(GMS / System Update / Documents)** On the first upgrade, live documents whose parent document is already gone are soft-deleted. This runs once. A document tree with more than 10,000 descendants, or more than 100 levels, is logged and left in place. **Action:** set `systemUpdate.deleteOrphanedDocumentChildren.enabled=false` to turn that cleanup off. To retry a tree that was left in place, delete nested documents until it is under those caps, set `SYSTEM_UPDATE_DELETE_ORPHANED_DOCUMENT_CHILDREN_REPROCESS=true` for the next upgrade, then unset it afterward.

- [#20111](https://github.com/datahub-project/datahub/pull/20111) **(Ingestion / CLI)** The `datahub recipe` commands (`probe`, `test-connection`, `validate`), first shipped in 1.7.0.14, now report more failures on the exit code that says who has to act: **2** your input, **3** the source, **1** DataHub, the connector or a missing package. Scripts and agents that branch on these codes will see these changes:

  - **Now exit 2 (fix your input):** a name the source does not list, such as a table name in the wrong case or a Mode space that does not exist (these could come back as an empty result with exit 0); a `probe filter` `--name` or `--parent` that is masked as `***` because it equals a secret (it used to be judged); a recipe connection URL whose scheme names no installed SQLAlchemy dialect, or is not a URL (was 3); a `probe sql` query the database rejects as wrong, such as a misspelled column (SQLSTATE class 42, was 3); and a `probe sql` query holding a comment or an optimizer hint, which is now refused before it runs.
  - **Now exit 1:** a database driver or other Python package that is not installed; the error names it (was 3). A connector that exits on its own (`SystemExit`) during `probe run` or `test-connection` is now exit 3 rather than whatever status it exited with, often 0.
  - **Now exit 3:** a response from the source that cannot be decoded or validated (was 2).
  - **Recipe variables:** a dotted reference such as `${gms.server}` no longer reads `~/.datahubenv`. Like `datahub ingest`, it now resolves to an empty string, and `datahub recipe validate` warns about it. A reference that takes part of a value (`${X:0:8}`, `${#X}`) is refused, because only whole values can be hidden in the output.

  **Action:** replace `${gms.server}` and `${gms.token}` in recipes with `${DATAHUB_GMS_URL}` and `${DATAHUB_GMS_TOKEN}`; reference whole variables only; remove comments from `probe sql` queries; and update any script that treats an empty probe result with exit 0 as "nothing there", since a wrong name is now exit 2. See [the CLI guide](../cli.md#recipe) for the exit codes.

- [#20163](https://github.com/datahub-project/datahub/pull/20163) **(Search / refresh interval)** Timeseries aspect indices and the usage-event index now default to 60 seconds instead of following `ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS`. Entity search, graph, and system metadata stay on that variable (default 3 seconds). Per-entity `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_ENTITIES` and per-aspect `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_ASPECTS` replace those defaults. A deployment that raised it keeps the raised value for those three only; timeseries and usage move to 60 seconds on the next system-update. **Action:** to keep the previous interval, set `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_TIMESERIES_SECONDS` and `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_USAGE_SECONDS`. A `refresh_interval` entry in `ELASTICSEARCH_INDEX_BUILDER_SETTINGS_OVERRIDES` is ignored, and a cluster `index.refreshIntervalSeconds` no longer changes the Elasticsearch refresh interval — use `index.refreshIntervals` on that cluster. The change is a settings update, not a reindex. Quickstart keeps timeseries and usage at 3 seconds.

- [#20244](https://github.com/datahub-project/datahub/pull/20244) **(Ingestion / SQLMesh)** SQLMesh model column (`schemaField`) URNs are now cased the same way as column lineage. They are lowercased when `convert_column_urns_to_lowercase: true` is set, or when it is unset and `convert_urns_to_lowercase` is in effect (set to `true`, or left unset with a Snowflake target). Recipes that match either case get new column URNs; dataset URNs don't change. **Action:** none for most users. The old-cased `schemaField` entities stop being emitted; with stateful ingestion and `remove_stale_metadata` on, the next run soft-deletes them once, and anything attached to them (tags, terms, descriptions) has to be re-applied to the new fields. Only set `convert_column_urns_to_lowercase: false` to keep the old casing if the warehouse recipe keeps column case too (Snowflake `preserve_column_case: true`); otherwise the new column lineage to the warehouse tables won't match their field paths.

- [#20244](https://github.com/datahub-project/datahub/pull/20244) **(Ingestion / SQLMesh)** Lineage on SQLMesh datasets is now restated on each run, as dbt does for its own datasets, instead of added as a patch. Dependencies removed from a SQLMesh project, and edges left by earlier runs, drop out on the next run, unless the model is left with no upstreams: then no lineage is emitted for it and its previous lineage stays, as with dbt. Lineage onto warehouse tables is still added as a patch. The SQLMesh recipe's `incremental_lineage` no longer has any effect and is deprecated; setting it to any value logs a warning. **Action:** none for most users. Lineage added by hand to a SQLMesh dataset is overwritten on the next run. If you ingest more than one SQLMesh environment, give each its own `env` or `platform_instance`, because SQLMesh dataset URNs don't include the environment and the last run's lineage wins.

- **(Ingestion / SAP Datasphere)** The connector now discovers Views and Analytic Models via the design-time dwaas-core listing by default (`discover_unexposed_views: true`), not only the consumption catalog. That closes dangling lineage edges to intermediate modelling views that are not Expose for Consumption. Runs may take longer (extra list + CSN calls) and emit more datasets. **Action:** none if you want the fuller inventory. Set `discover_unexposed_views: false` for the previous catalog-only discovery.

- **(Actions / Kafka)** The DataHub Actions Kafka event source now applies Kafka client properties from `KAFKA_PROPERTIES_*` environment variables (for example `KAFKA_PROPERTIES_SECURITY_PROTOCOL`, `KAFKA_PROPERTIES_SASL_MECHANISM`, `KAFKA_PROPERTIES_OAUTH_CB`), the variables the Helm chart already sets on the actions pod. Previously they were ignored unless the action recipe copied each one into `connection.consumer_config`, so pipelines such as the bundled ingestion executor connected with PLAINTEXT on SASL/SSL/MSK-IAM clusters. Values in `consumer_config` still take precedence, and Java-only or schema-registry properties that librdkafka rejects are skipped. **Action:** none for most deployments. If the actions pod has `KAFKA_PROPERTIES_*` variables that do not describe how it should connect, remove them, override them in `consumer_config`, or set `DATAHUB_ACTIONS_KAFKA_ENV_PROPERTIES_ENABLED=false` to restore the old behaviour. See [Kafka Event Source](../actions/sources/kafka-event-source.md#consumer-properties-from-environment-variables).

- **(GMS / MAE / MCE / System Update)** DataHub no longer produces or consumes `DataHubUpgradeHistory_v1` (or the pgQueue equivalent). GMS, MAE, and MCE startup no longer wait for that marker. New code can serve mixed `schemaVersion` SQL via ZDU read (and write) mutators; `MigrateAspects` already runs as a non-blocking sweep after pods are live. Compose still starts those services after blocking system-update (`depends_on` / `service_completed_successfully`). Helm/Argo pre-hooks remain the place to finish blocking index work before a rolling update. Pipelines that render the chart and apply the YAML themselves must run those same three phases in order. See [Upgrading with rendered manifests](../deploy/rendered-manifest-upgrade.md). **`helm rollback` is not a reason to keep this topic:** a rolled-back image reads its own indices, the `{gitVersion}-{revision}` payload often does not change unless Helm bumps `DATAHUB_REVISION`, and dedicated ZDU rollback work owns a real downgrade path. Existing clusters do **not** need to delete the Kafka topic; leftover messages with internal schema id 8 will not deserialize and can be ignored. Unused env vars `DATAHUB_UPGRADE_HISTORY_*` and `BOOTSTRAP_SYSTEM_UPDATE_WAIT_FOR_SYSTEM_UPDATE` are no-ops and can be dropped from values. Internal schema id **8** is reserved (`RESERVED_8`) and must not be reused.

- **(Ingestion / dbt)** A dbt semantic model is a logical structure defined in YAML in your dbt project, not a table in the warehouse, and the connector was handling it as a physical one. Two things change as a result:

  - **The dataset urn changes.** A semantic model was named `<database>.<schema>.<semantic_model_name>`, using the database and schema of the dbt model it sits on. It is now named from dbt's own unique id, `semantic_model.<project>.<semantic_model_name>`, the same way exposures are already named. This also fixes a silent data-loss bug: when a semantic model has the same name as the model it is built on - which is dbt's own documented convention (`- name: orders` with `model: ref('orders')`) - the two produced an identical urn, and the semantic model, emitted last, overwrote the model's real warehouse schema, subtype and properties with no warning. Where that was happening, the model's metadata was already being lost on every run.
  - **The warehouse-side entities disappear.** A semantic model no longer produces a dataset on the target platform, a sibling relationship, or lineage into one. Those entities described tables that never existed.

  Both the old dbt-side datasets and the warehouse-side phantoms are orphaned by this change. **Action:** re-ingest with `stateful_ingestion.enabled: true`, which soft-deletes both; without it they are left behind with no owner. Governance authored on the old urns - owners, tags, glossary terms, documentation, and column-level tags and terms - does not move to the new urn, and no automated migration is provided; re-apply it if you need it. Separately, `materialized_node_pattern` no longer filters semantic models, since they have no materialized location; use `node_name_pattern`, which matches the dbt unique id.

- #19930 **(Ingestion / MSSQL)** A stored procedure whose body only calls other procedures now emits a `dataJobInputOutput` aspect. Its lineage was previously discarded, because the keep-check looked only at the dataset arrays. The aspect is a full upsert on the default `incremental_lineage: false`, so lineage added by hand on such a procedure is overwritten on every run. This happens without opting in. **Action:** set `incremental_lineage: true` on the MSSQL recipe if procedures in your instance carry lineage added through the UI; see the entry under Other Notable Changes for what else that flag changes.

- **(GMS / Logging)** GMS no longer writes DEBUG-level logs to `gms.debug.log` by default. Debug logging has a reasonably high performance cost and is rarely useful outside of active troubleshooting. Local dev/debug Docker Compose stacks (e.g. `./gradlew quickstartDebug`) are unaffected and keep it enabled. **Action:** to restore the old behavior elsewhere, set the JVM system property `-Dlogging.appender.debug_file.level=DEBUG` on the GMS process (for example via `JAVA_OPTS` in your Helm values or Docker Compose env).

- [#19898](https://github.com/datahub-project/datahub/pull/19898) **(Ingestion / DataHub Lite)** DataHub Lite's storage engine is now pluggable, and the default for new instances is **SQLite** rather than DuckDB. Both engines are selected by the `lite.type` config key (`sqlite` or `duckdb`) and share the same schema, CLI, and REST API. DuckDB is unchanged but has moved out of the `datahub-lite` extra into its own: `acryl-datahub[datahub-lite,duckdb]`. Because SQLite ships with Python, `acryl-datahub[datahub-lite]` now installs on platforms with no DuckDB wheel (Linux armv7l, aarch64). The default database file for new instances is `~/.datahub/lite/datahub.db`; `~/.datahub/lite/datahub.duckdb` is untouched. The two file formats are not interchangeable: a DuckDB file cannot be opened with `type: sqlite`, or the other way around. **Action:** existing DuckDB users keep their instance and config as-is, but must add the `duckdb` extra to their install; without it, `datahub lite` reports that the `duckdb` type is disabled and names the extra. Users of the `datahub-lite` **sink** who relied on the default path get a new, empty `datahub.db` unless they pin `type: duckdb` and `file: ~/.datahub/lite/datahub.duckdb` in the recipe; the CLI warns when it creates a fresh store next to an existing `*.duckdb` file. To switch an existing instance to SQLite, run `datahub lite export --file lite_export.json`, then `datahub lite init --type sqlite` and `datahub lite import --file lite_export.json`. Exact-flavor searches are portable between the two: both engines support the `->` and `->>` JSON operators (SQLite 3.38+).

- #20325 **(Ingestion / Python SDK)** The `cloud` pip extra has been removed from `acryl-datahub`. It was an undocumented alias that only installed the separate `acryl-datahub-cloud` package. Note that `pip install 'acryl-datahub[cloud]'` does not fail on a removed extra — pip prints a warning and installs `acryl-datahub` without the cloud package. **Action:** install the package directly instead: `pip install acryl-datahub-cloud`. It pins the matching `acryl-datahub` version, so it can be the only package you name.

- [#20082](https://github.com/datahub-project/datahub/pull/20082) **(GMS / Semantic search)** Semantic search now checks that each query embedding has the vector dimension configured for the active model (`semanticSearch.models.<model>.vectorDimension`) and fails the query with a clear error when it does not, instead of sending a mismatched vector to the search engine. By default, changing `vectorDimension` does not rebuild an existing semantic index, so a deployment whose setting no longer matches its embedding model may have kept working against an index built with the model's real dimension. After upgrading, its semantic queries fail with `Embedding provider returned <N> dimensions for model '<model>'; configured mapping expects <M>`. **Action:** none if semantic search is off or the dimension setting matches the model. Otherwise set the `vectorDimension` of the model named in the error to the size that model returns: `ELASTICSEARCH_SEMANTIC_VECTOR_DIMENSION` (Helm: `global.datahub.semantic_search.vectorDimension`) for `text_embedding_3_large`, `LOCAL_EMBEDDING_VECTOR_DIMENSION` for `nomic_embed_text`. For `gemini_embedding_001` on Vertex AI, whose default output (768) never matched its default mapping (3072), set `VERTEX_AI_EMBEDDING_OUTPUT_DIMENSIONALITY=3072`; it sets both, so the existing index mapping stays valid.

- [#19899](https://github.com/datahub-project/datahub/pull/19899) **(Sigma ingestion)** A Sigma run now **fails** when one of its entity listings (workspaces, workbooks, datasets, data models, or the `/files` metadata behind workbooks and datasets) cannot be read. Previously such a run succeeded with a warning and then soft-deleted everything that listing would have returned, as if it had been removed from Sigma. **Action:** treat a newly failing run as a real problem, not new noise — the report names the failing listing and what to do about it. The likeliest cause is `/v2/datasets`, since Sigma ended dataset support on 2026-09-15; once that endpoint returns 404/410 for you, set `ingest_datasets: false`, which stops ingesting Sigma Datasets and soft-deletes the ones you already have. A token without Data Model access also starts failing, on a 403 from `/v2/dataModels` that used to be only a warning: grant it that scope, or set `ingest_data_models: false`.

- [#19880](https://github.com/datahub-project/datahub/pull/19880) **(SAP Analytics Cloud ingestion)** Stories and applications no longer browse under a language-specific root folder. SAC returns its built-in public root folder in a resource's `ancestorPath` localized to the tenant/resource language (for example `Public` in English and `Öffentlich` in German), which previously split one physical root into a separate browse-path tree per language. The first `ancestorPath` segment is now rewritten to a single canonical label (`Public` by default, configurable via `public_root_folder_name`), so all public content shares one `Public/...` tree. Only a first segment matching `public_root_folder_aliases` (defaults to `Public` / `Öffentlich`, case-insensitive) is rewritten; other shared roots that SAC can also return (such as a team/workspace root like `Default`) are left unchanged rather than merged into the public tree. User-created sub-folders are unchanged. **Action:** if you have a `folder_pattern` rule, a saved browse-path filter, or a bookmarked browse URL that targets a localized root such as `Öffentlich`, rewrite it against the canonical `Public/...` root, because `folder_pattern` is now matched against this canonicalized browse path and a stale localized rule silently stops matching. If your tenant's public root uses a language whose label is not in `public_root_folder_aliases`, add it there. Alternatively, set `public_root_folder_name` to `null` to keep the previous localized behavior. If you have no such rules, no action is required.

- [#19516](https://github.com/datahub-project/datahub/pull/19516) **(Ingestion / Data lakes)** Data lake ingestion now skips files whose extension is not listed in `file_types`. Compressed files are checked by their inner extension; files such as `archive.gz` require `default_extension`. **Action:** Add required extensions to `file_types`, or set `default_extension` for extensionless or compressed files.

- [#19881](https://github.com/datahub-project/datahub/pull/19881) **(SAP Analytics Cloud ingestion)** SAC model datasets are no longer placed under the meaningless `t` > `4` browse tree. SAC exposes no folder for a model (most are private/embedded models created by a data import), so GMS previously derived a browse path by splitting the dotted internal dataset name (`t.4.<hash>:<hash>`), producing a `t` > `4` tree. Models now browse under a single synthetic `Models` root that the connector invents (SAC has no such folder). `folder_pattern` does not apply to model browse paths. **Action:** Re-ingest to move existing models out of the old `t`/`4` tree, and update any saved browse-path filter or bookmarked browse URL that pointed at the old model tree.

- **(GMS / Search backend)** Elasticsearch 7.x is no longer a supported search backend. DataHub requires **Elasticsearch 8.x** or **OpenSearch 2.x or 3.x**. Elasticsearch 9.x is **not** a certified backend: auto-detect still maps a 9.x cluster onto the Elasticsearch 8 client, but there is no ES9 CI coverage and known gaps remain (for example Analytics query DSL). GMS fails startup if it detects a 7.x cluster, if `ELASTICSEARCH_SHIM_ENGINE_TYPE` is set to `ELASTICSEARCH_7` / `ES7`, or if OpenSearch is running **Elasticsearch compatibility mode** (`compatibility.override_main_response_version`, which makes `GET /` report `7.10.2`). That compatibility mode is not treated as OpenSearch 2/3. **Action:** upgrade Elasticsearch 7 clusters to 8.x (or OpenSearch 2/3) before this DataHub version; on OpenSearch, turn compatibility mode off so the cluster reports its real 2.x/3.x version. Helm values that still set engine type `ELASTICSEARCH_7` must be changed to auto-detect or a supported type.

- **(GMS / Lineage)** Chart, dashboard, and dataset may take a Metric as an upstream; those edges are stored on the shared `upstreamMetrics` aspect (`ConsumesMetric`). OpenAPI and Rest.li writes of `upstreamMetrics` require **Edit Lineage** or **Edit Entity** on the consumer and each destination Metric. A Dataset cannot both consume a Metric via `upstreamMetrics` and appear on that Metric's `metricUpstreams.datasetUpstreams`. **Action:** automation that sent unsupported `updateLineage` pairs (for example Metric as the downstream, or DataJob↔Metric) will now receive an error instead of a silent no-op. Use `metricUpstreams` to attach a dataset to a Metric. Grant **Edit Lineage** to any client that writes `upstreamMetrics` outside the UI.

- [#20195](https://github.com/datahub-project/datahub/pull/20195), [#20196](https://github.com/datahub-project/datahub/pull/20196), [#20197](https://github.com/datahub-project/datahub/pull/20197), [#20218](https://github.com/datahub-project/datahub/pull/20218) **(GMS / Search V3 index mappings)** Every Search V3 entity document (`*index_v3`) stores its aspects' searchable fields at the top level, as keywords, numbers and dates that filters, facets, sorts and browse read with the V2 field names, as well as under `_aspects` (structured properties only at the top level). Full-text search reads a few shared fields instead, `name`, `name_1`, `qualifiedName`, `description`, `other` (structured properties are searched on their own fields; see the note at the top of this section), the only analyzed full-text fields of a V3 index (see "Shared search fields on Search V3" in [Extending the Metadata Model](../modeling/extending-the-metadata-model.md)). V3 keyword reads run the Stage 1 query of [#20213](https://github.com/datahub-project/datahub/pull/20213) and its light query of [#20216](https://github.com/datahub-project/datahub/pull/20216) over these shared fields, so V3 ranks differently than that query on per-field indices: it has no word-gram clauses, which rank a name higher for holding two to four of the query's words next to each other, the shared fields' weights replace `@Searchable` boost scores in its word matches (a match of a root field's whole value, such as an exact name, keeps them), the light query cannot leave out `ldap`, `flowId`, `jobId`, `cluster` or glossary term definitions, which share a field with other values, and an `id` is matched analyzed only through `other`, which the fully qualified name match reads along with `qualifiedName`. On V3, matched fields are found from the document's values after the query and only list the names, descriptions, tags, glossary terms and urn a hit matched on, never a column, a document's text or a custom property (so the bundled `excludeColumnHighlight` field configuration changes nothing there). The word-gram factors and `partial.urnFactor` of the search configuration have no effect on V3, field configurations do not remove the urn from V3 search and add or remove whole shared fields on V3 (removing a field that lands in `other` changes nothing), and custom query configurations that name `.delimited`, `.ngram` or word-gram subfields match nothing on V3. A structured `/q` query that names a URN field, such as `/q tags:pii`, matches that field's whole value on V3, where V2 matched its parts; use a wildcard (`tags:*pii*`) or a plain query instead. The `_search.tier_N` fields are no longer created, and `searchIndexed` is still accepted but has no effect. An existing V3 index cannot pick this up in place. Until it is rebuilt, the search engine rejects writes to it. system-update logs an error naming the index, and while V3 serves reads (V3 keyword or semantic reads on, or the V2 indices off) it fails until the index is rebuilt or those reads are turned off. Until every document is rewritten, V3 reads miss the fields of documents written before the upgrade, so filters, facets and full-text search can leave them out, and the soft-delete, hidden-lifecycle-stage and latest-version exclusions do not apply to them; keep V3 keyword and semantic reads (`ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED`, `ELASTICSEARCH_ENTITY_INDEX_V3_SEMANTIC_READ_ENABLED`) off until RestoreIndices has finished. Deployments that turned the V2 indices off (`ELASTICSEARCH_ENTITY_INDEX_V2_ENABLED=false`) always read V3, so their system-update fails until the rebuild, and their search misses older documents until RestoreIndices has finished. **Action:** none if Search V3 write (`ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED`) was never turned on. Otherwise run system-update once with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` to rebuild the V3 indices, then run RestoreIndices so every document is rewritten in the new shape, with `-a clean` if V3 documents were written under URL-encoded IDs (see the Search V3 document IDs note above). The reindex flag applies to every index with a pending mapping change, not only V3. If `ELASTICSEARCH_ENTITY_INDEX_V3_MAPPING_CONFIG` points at your own copy of the V3 mapping file, remove its `tier_*` dynamic template and the `copy_to` on `urn` first, because the tier analyzers are gone; `ELASTICSEARCH_ENTITY_INDEX_V3_ANALYZER_CONFIG` must not be empty, and if it or a cluster's own `ELASTICSEARCH_CLUSTERS_SECONDARY_ANALYZER_CONFIG` (which falls back to the main file when blank) points at your own copy of the V3 analyzer file, that copy needs the `v3_*` analyzers, the `v3_word_tokenizer` and the `v3_underscore_parts` filter of the bundled `search_entity_analyzer_config.yaml`, since V3 indices cannot be created without them. If you upgraded to a release that has only some of these changes, run the same rebuild and RestoreIndices again after upgrading to the release that has all of them. system-update reports a V3 index without the shared search fields the same way, as an error that stops it while V3 serves reads; until the rebuild, V3 full-text search finds only exact names and urns. Autocomplete returns nothing whenever V3 keyword reads are on (see the Search V3 autocomplete note above). An index rebuilt before legacy browse moved to V3 still maps `browsePaths` as a keyword, with no hierarchy analyzer and no depth, so legacy browse on V3 returns nothing until the rebuild and RestoreIndices have run. To roll back to an earlier version afterwards, delete the `*index_v3` indices before starting it (its system-update creates them again in its own shape, since it cannot copy documents in the new shape into them), then run RestoreIndices. See [Search and Graph Reindexing](./restore-indices.md).

- [#20214](https://github.com/datahub-project/datahub/pull/20214) **(GMS / Search V3 structured property search)** Superseded by the Search V3 structured property note at the top of this section. Previously, full-text search matched `string`, `rich_text` and `urn` structured property values by copying them into `_search.structuredProperties` at weight 0.8 (see "Shared search fields on Search V3" in [Extending the Metadata Model](../modeling/extending-the-metadata-model.md)); that intermediate light query also read the shared field for a single word or a dotted name. Matched fields did not list a structured property. `excludeFromFullTextSearch` kept a property out of that shared field; Search V3 no longer uses it. The rebuild described below filled the shared field. **Action:** none if Search V3 write (`ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED`) was never turned on. Otherwise run system-update once with `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true`, `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` and `ENABLE_STRUCTURED_PROPERTIES_COPY_TO_MISMATCH_REINDEX=true` (its default), then run RestoreIndices. System-update then maps every structured property from its definition and reindexes each V3 index whose structured property `copy_to` differs, which copies the values already indexed into the new field (see the structured property `copy_to` reindex note below); RestoreIndices also indexes values written before their property was mapped. All three are needed: without the first, a structured property difference does not start a reindex, without the second system-update does not reindex, and without the third a `copy_to` difference does not start one. Together they also reindex any other index, V2 included, whose mappings changed or whose structured property mappings differ from the definitions. When this ships in the same upgrade as the Search V3 index mappings change above, add `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` to that change's system-update run; its RestoreIndices covers this change as well. If that reindex fails, recreate the V3 indices instead: turn V3 keyword and semantic reads off; stop everything that writes to search (GMS, the MAE and MCE consumers, and ingestion), because a write after the delete creates a V3 index without its mappings; delete the V3 indices by name, listing them with `GET _cat/indices/*index_v3*`, which also shows the timestamped indices that an earlier reindex left behind each alias (Elasticsearch 8 rejects wildcard deletes by default); run system-update with `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true`; then start the services again and run RestoreIndices. Deployments with the V2 indices off have no search results until that RestoreIndices finishes. See [Search and Graph Reindexing](./restore-indices.md).

- [#19573](https://github.com/datahub-project/datahub/pull/19573) **(Spark lineage / Databricks Unity Catalog)** `acryl-spark-lineage` now bundles OpenLineage 1.53. When Databricks Unity Catalog is enabled (`spark.databricks.unityCatalog.enabled=true`) and DataHub symlink resolution remains enabled (`spark.datahub.disableSymlinkResolution=false`, the default), table symlinks now use a stable `unity-catalog` namespace and the fully qualified `<catalog>.<schema>.<table>` name. With the default `spark.datahub.metadata.dataset.hivePlatformAlias=hive`, the logical dataset URN therefore changes from `urn:li:dataset:(urn:li:dataPlatform:hive,<schema>.<table>,<env>)` to `urn:li:dataset:(urn:li:dataPlatform:hive,<catalog>.<schema>.<table>,<env>)`; a configured platform instance or different Hive platform alias is preserved in the corresponding URN. Existing lineage and dataset references against the old URN are not migrated automatically. **Action:** after deploying the upgraded agent, re-run affected Spark workloads to emit lineage against the catalog-qualified URNs, verify the new edges, then remove stale edges or old logical dataset entities using your normal lineage and entity cleanup process. Jobs with symlink resolution disabled continue to use the physical storage identity and are unaffected. Two related notes: DataHub's Unity Catalog ingestion source uses the `databricks` platform, so set `spark.datahub.metadata.dataset.hivePlatformAlias=databricks` if you want Spark lineage to attach to the datasets that source ingests. Because these symlinks no longer carry a storage-location namespace, `spark.datahub.metadata.dataset.connections.<olNamespace>` entries keyed on that location no longer apply to Unity Catalog tables; the global platform instance and env still do.

- #19891 **(Ingestion / SQL Profiling)** The profiling config classes have been renamed to drop their Great Expectations prefix, now that the GE profiler is gone: `GEProfilingConfig` is now `ProfilingConfig` and `GEProfilingBaseConfig` is now `ProfilingBaseConfig`, both moved from `datahub.ingestion.source.ge_profiling_config` to `datahub.ingestion.source.profiling.config`. Unity Catalog's `UnityCatalogGEProfiler` is now `UnityCatalogProfiler` (moved from `datahub.ingestion.source.unity.ge_profiler` to `datahub.ingestion.source.unity.profiler`). **No recipe changes are needed** — every `profiling.*` config option keeps its name and behavior. **Action:** only if you maintain a custom ingestion source that imports these classes directly, update the import path and class name.

- [#19906](https://github.com/datahub-project/datahub/pull/19906) **(Ingestion / openapi)** `forced_examples` values must now be lists of scalars (str/int/float/bool); a `null` or object entry is rejected instead of being silently stringified as `"None"` in the composed URL (booleans are coerced via int, so `true`/`false` become `"1"`/`"0"`). `schema_resolution_max_depth` is now bounded to `1..100` (previously any integer was accepted); `0` or a value above `100` now fails validation. **Action:** none if your recipe used scalar `forced_examples` values and left `schema_resolution_max_depth` within `1..100`. Fix any recipe relying on the old lenient behavior.

- [#19430](https://github.com/datahub-project/datahub/pull/19430) **(Ingestion / BigQuery)** `enable_legacy_sharded_table_support: false` now takes effect reliably. The flag is applied by overwriting process-wide state on `BigqueryTableIdentifier`, but only the `true` branch ever assigned it, so in a process that had already constructed a BigQuery source with the flag enabled (the default) — for example an executor running several recipes — a later source setting it to `false` was silently ignored and kept collapsing sharded tables to the base name. **Action:** if you set `enable_legacy_sharded_table_support: false` and saw it apply inconsistently, it will now apply on every run; expect sharded tables to move to their `_yyyymmdd` URNs on the runs where it previously failed to take effect.

- [#16478](https://github.com/datahub-project/datahub/pull/16478) **(GMS / Structured Properties)** Policies that set the experimental `privilegeConstraints` filter to scope **Edit Entity** or **Edit Entity Properties** (today only usable to constrain tag URNs) now also apply that filter to structured-property writes, enforced by `StructuredPropertyPrivilegeConstraintsValidator`. Previously structured-property writes ignored `privilegeConstraints` entirely. Because a tag-URN filter never matches a `urn:li:structuredProperty:...` sub-resource, a policy with `privilegeConstraints` set can now deny structured-property writes that were previously allowed under it. **Action:** before upgrading, review any policy that sets the experimental `privilegeConstraints` field and confirm it should also restrict structured-property writes; if not, add a separate unconstrained policy granting **Edit Entity** / **Edit Entity Properties** for structured properties. Toggle via `metadataChangeProposal.validation.privilegeConstraints.enabled` (default `true`).

- #17678 **(Ingestion / Trino)** For catalogs listed in `catalog_to_connector_details`, an explicit `connector_database` now always builds a three-tier (`database.schema.table`) connector-source URN, taking precedence over the two-tier connector list (`clickhouse`, `hive`, `glue`, `mysql`, `iceberg`, and now `oracle`). Previously the two-tier list was checked first, so `connector_database` was silently ignored for those connectors and the URN was always two-tier (`schema.table`). This changes the `Siblings` and `UpstreamLineage` target URNs for any two-tier catalog that also sets `connector_database`. For Oracle catalogs the configured `connector_database` is folded to lowercase when it is all-uppercase, mirroring the identifier normalization the `oracle` source applies, so a value copied verbatim from Oracle (e.g. `ORCLPDB1`) still matches the native URN; other platforms use the value as given. **Action:** drop `connector_database` from `catalog_to_connector_details` entries for two-tier connectors to keep the previous two-tier URNs. Keep it only where the native platform really is ingested three-tier — for example Oracle ingested with `add_database_name_to_urn: true`, or StarRocks reached through Trino's `mysql` connector.

- #17678 **(Ingestion / Trino)** `oracle` and `starrocks` are now part of the known connector-platform mapping, so Trino catalogs backed by them emit `Siblings` and `UpstreamLineage` to the native platform instead of being skipped. Because Trino lowercases identifiers in `information_schema`, catalogs whose source identifiers are quoted/mixed-case (common for Oracle) will generate lowercased URNs that do not match the case-preserving URNs produced by the native `oracle` ingestion, which creates unmatched sibling/lineage targets. **Action:** if you ingest an Oracle- or StarRocks-backed Trino catalog and rely on unquoted (uppercase) or mixed-case source identifiers, confirm the generated URNs line up with your native ingestion before upgrading — see the Trino source docs for the case, two- vs three-tier, and StarRocks-via-`mysql` caveats.

- [#20315](https://github.com/datahub-project/datahub/pull/20315) **(Ingestion / Glue)** Tables shared through a Lake Formation **database-level** resource link now get an upstream lineage edge to the shared table in the owning account, the same as table-level resource links already did. They are also now named with your own Glue ingestion's platform instance. Previously, when `catalog_to_platform_instance` mapped the owning account, these tables were named with the owning account's instance combined with your local link database name, so they matched neither account's real dataset. If your link database had the same name as the owning database, they could overwrite the owner's dataset. **Action:** keep the owning account in `catalog_to_platform_instance` so the new lineage edge points at the owner's dataset. If you used that mapping with database-level resource links, the affected datasets move to new URNs under your own platform instance. With stateful ingestion enabled, the old datasets are normally removed on the next run, but this is best-effort: if the move changes more than `stateful_ingestion.fail_safe_threshold` percent of the entities (default 75%), the run skips stale-entity removal and reports a failure. In that case, raise the threshold for one run or delete the old datasets manually. Without stateful ingestion, delete them manually. **Caution:** if your link database had the same name as the owning database, the old URN is the owner's own dataset. Stateful ingestion may then soft-delete the owner's dataset until the owner's next Glue ingestion run restores it, and you must not delete that URN manually. Separately, a resource link of either kind (table-level links included) whose owner resolves to the link's own URN, because the owning account is not in `catalog_to_platform_instance` (or is mapped to the same `platform_instance`/`env`) and the link's database and table names match the owner's, is now reported as a "Resource link owner catalog not mapped" warning instead of a debug log, so those runs finish as succeeded with warnings. As before, no lineage is emitted for these links. **Action:** map the owning account to the `platform_instance`/`env` its own Glue ingestion uses, or give one of the ingestions a distinct `platform_instance`.

- [#20282](https://github.com/datahub-project/datahub/pull/20282) **(Ingestion / Databricks)** Unity Catalog usage no longer looks up tables in DataHub while processing query history. Usage statistics, operations and dataset status are written only for tables the recipe itself ingests, as in the Snowflake, BigQuery and Redshift connectors. A usage-only recipe (`include_tables: false` and `include_views: false`) is instead scoped by its `catalogs`, `catalog_pattern`, `schema_pattern` and `table_pattern` (and, for `hive_metastore` tables, `include_hive_metastore`), and writes usage for those tables without taking ownership of them, so it never changes their status or soft-deletes them. Tables from other catalogs still appear as subjects on Query entities; a query that touches only another catalog's tables is emitted by the recipe that ingests that catalog when it uses the system-tables usage path with `include_queries` and `include_query_usage_statistics` enabled. With `include_column_usage_stats` or the API usage path, column-level usage of `SELECT *` over a table another recipe ingests is no longer resolved, because that table's schema is not looked up. Lineage and usage URNs for tables the recipe does not ingest now keep a mixed-case `platform_instance` as written instead of lowercasing it, matching the URNs the connector emits. With the deprecated `include_metastore: true`, usage is no longer written: it went to URNs that matched no ingested table, and the run now reports a warning instead. **Action:** if you kept metadata out of DataHub with deny-all patterns to collect only usage, set `include_tables: false` and `include_views: false` instead; such a recipe now emits no usage and reports a warning. If stateful ingestion is enabled, run a recipe once with `stateful_ingestion.ignore_old_state: true`, then remove the setting, when it is a usage-only or deny-all recipe (upgrading from any earlier version), or when you run several Databricks recipes and are upgrading from 1.7.0.14 or 1.7.0.15rc1. Checkpoints written by those setups can list datasets that other recipes own; ignoring the old state once replaces the checkpoint without soft-deleting them or failing the run on `fail_safe_threshold`. Stale datasets the recipe itself owns are not removed during that one run.

- [#20350](https://github.com/datahub-project/datahub/pull/20350) **(Ingestion / Hive, Presto)** The `hive` and `presto` sources no longer use PyHive (`acryl-pyhive`). Hive and Spark Thrift Server connections now go through [impyla](https://github.com/cloudera/impyla), and Presto connections through [presto-python-client](https://github.com/prestodb/presto-python-client). Existing recipes keep working: the PyHive-style `options.connect_args` (`auth`, `kerberos_service_name`, `http_path`, `ssl_cert`, `configuration` for Hive; `protocol`, `requests_kwargs`, `session_props` and the `Kerberos*` arguments for Presto) are translated to the new drivers. A recipe using the rarely needed `thrift_transport` or `requests_session` arguments, or a `requests_kwargs` key other than `verify`, `cert`, `auth` or `timeout`, now fails with an error naming the unsupported argument. The `databricks+pyhive` scheme of the `hive` source has been removed, along with the `databricks-dbapi` dependency. **Action:** move Databricks recipes that use `scheme: databricks+pyhive` to the [Databricks](https://docs.datahub.com/docs/generated/ingestion/sources/databricks) source (set `include_hive_metastore` for legacy `hive_metastore` tables). If you installed `acryl-pyhive` yourself for Hive Metastore Kerberos authentication, it is no longer needed.

- **(Ingestion / Azure Data Factory)** Two new options, `databricks_default_catalog` and `databricks_catalog_map`, let ADF fully qualify its Databricks lineage as `catalog.schema.table` (or `metastore.catalog.schema.table`), since ADF's own API exposes neither a catalog nor a metastore. By default nothing changes: Databricks references stay `schema.table` with no `platform_instance`, which matches a default Unity Catalog recipe. When a `databricks_catalog_map` entry sets `metastore` (the shape the Unity Catalog source produces with `include_metastore`), ADF also adds the workspace ID parsed from the linked service's workspace URL (e.g. `adb-1234567890123456`) as the `platform_instance`, the same way that source does. **Action:** none for existing recipes. If you set `metastore` and your Unity Catalog recipe uses an explicit `platform_instance` or `workspace_name`, add a matching `platform_instance_map` entry for that ADF linked service; an empty value there turns the derived `platform_instance` off.

- **(Ingestion / Azure Data Factory)** Static (no-execution-history) lineage for SQL Server/Synapse/ODBC, MySQL, PostgreSQL, MongoDB, and Oracle linked services now automatically qualifies a 1- or 2-part table/collection reference (e.g. `dbo.Orders` or `Orders`) with a default database/catalog resolved from the linked service's own connection details (the `Initial Catalog`/`Database` segment of a connection string, a standalone `database` property, or an Oracle service-name hint) — matching the fully-qualified shape the per-run execution-history lineage path already produced. Previously, these linked services' static lineage left the database/catalog segment off entirely, so it frequently pointed at a disconnected dataset entity instead of the one actually ingested from the source database (which is normally identified with its database name included). **Action:** none required — lineage becomes more precise automatically, and no config change is needed to opt in. If the resolved default database doesn't match where a particular pipeline's table actually lives (e.g. a cross-database query against a catalog other than the connection's own default), the new dataset URN will point at the wrong database; enable `stateful_ingestion` so the previous, disconnected dataset reference gets soft-deleted once the correct one takes its place.

- [#20606](https://github.com/datahub-project/datahub/pull/20606) **(GMS / OpenAPI)** When an API client adds or removes a tag, or writes a structured property, that its policies' `privilegeConstraints` do not allow it to modify, the OpenAPI endpoints now reject the write with **403 (Authorization Error)** instead of **400 (Bad Request)**. Nothing else changes: the write is still refused and the error message is the same. **Action:** if a client or script checks for a 400 to detect this case, update it to also expect 403.

### Known Issues

### Potential Downtime

### Deprecations

- [#20460](https://github.com/datahub-project/datahub/pull/20460) **(Metadata model)** Audit stamps that only repeat the DataHub write are deprecated in favor of `systemMetadata.aspectCreated` and `systemMetadata.aspectModified` (Search V3 copies `_system.created.time`, `_system.created.actor`, `_system.modified.time`, and `_system.modified.actor`). This covers incidents, views, ownership types, lifecycle stage types, page templates, page modules, files, secrets, posts, documents, APIs, agent skills, and AI agents, plus the existing deprecations on domains, groups, and structured property definitions. The fields remain and are still indexed on Search V2. Search V3 does not index them. **Action:** read and write the system metadata stamps for these records. Do not add new writers that depend on the deprecated fields.

- **(Frontend / `/admin`)** `GET /admin` and `GET /health` on the Play port (9002) are deprecated as health checks. They still return `200 GOOD` (or `503` during graceful shutdown) so existing monitors keep working, but they run on the Play connection table and can time out while the process is up. Use `GET /health/live` and `GET /health/ready` on `MANAGEMENT_SERVER_PORT` (default 4319). **Action:** point Kubernetes liveness and readiness, Docker healthchecks, and any other prober at those management paths. Do not add new checks against `/admin`. The route will be removed in a later release after charts and monitors have moved.

### Other Notable Changes

- [#20425](https://github.com/datahub-project/datahub/pull/20425) **(Ingestion / Fabric OneLake)** Lakehouse tables that are OneLake shortcuts are now tagged `shortcut` and carry their origin as custom properties. This is on by default (`shortcuts.enabled: true`), so each run now calls the OneLake Shortcuts API once per lakehouse. If the ingestion identity cannot read shortcuts, the run reports a "Failed to List Shortcuts" warning and ingests the tables without the tag. Set `shortcuts.enabled: false` to turn it off.
  Table listings that fail part-way (access refused on a schemas-enabled lakehouse, or a truncated catalog) are now reported as a "Failed to Process Tables" warning, and that item's tables from the previous run are kept instead of being removed by stale metadata removal. A warehouse with no OneLake catalog (for example a staging warehouse) is reported as information, not a warning. **Action:** none, unless you want to turn shortcut detection off.

- [#19521](https://github.com/datahub-project/datahub/pull/19521) **(Actions / Glossary term propagation)** The OSS `term_propagation` action now propagates glossary terms applied at the **column** level to downstream datasets. Previously a column-level application resolved lineage against the field's `schemaField` URN, matched no dataset-level lineage, and silently propagated nothing (no log line, empty `failed_events.log`). **Term removals now propagate as well**: removing a propagated term from the source removes it from downstream datasets, whereas before removals were a no-op and downstream terms accumulated and went stale. The action is now shipped in the actions image as a **default-off** pipeline, enabled with `DATAHUB_ACTIONS_TERM_PROPAGATION_ENABLED=true`; deployments that do not enable it are unaffected. **Action:** none by default. If you already run `term_propagation`, expect column-level applications and removals to now take effect on downstream datasets. A removal is only propagated once the source no longer carries the term on any field or at the dataset level. Propagated terms are now attributed to the action, and a propagated removal deletes only that attributed entry: a term a user applied directly to a downstream dataset is kept. Terms propagated by earlier versions carry no attribution, so they are treated as user-applied and are not removed.

- **(GMS / Async ingestion audit trail)** Changes ingested with async mode (the default for the `datahub-rest` sink) now record the user or service account that sent them. Before, they were recorded as `urn:li:corpuser:__datahub_system`, because the change is written later from the queue. The aspect's created-by, the change log's actor, and the entity change events built from it now name the sender as `actor`, with the system user as `impersonator`. Changes written directly to the metadata change proposal topic, bypassing GMS, are still recorded as the system user, unless the producer sets the `X-DataHub-Attributed-Actor` proposal header. Anything that can write to that topic is trusted to set it correctly. The Slack and Teams actions in `datahub-actions` with `suppress_system_activity` enabled no longer treat these changes as system activity, so they now send notifications for async ingestion, as they already did for sync ingestion. **Action:** if you detect ingestion writes by checking for `__datahub_system` as the actor, check `impersonator` instead.

- **(GMS / MCE consumer)** When the batch MCE consumer (`MCP_CONSUMER_BATCH_ENABLED=true`, the default) receives a queued change that fails validation, it now sends only that change to the failed proposal topic and writes the other changes from the same batch. Before, every change in the batch was sent to the failed proposal topic and none were written. A queued change that cannot be read at all, such as one with a malformed URN, now also goes to the failed proposal topic; before, it was dropped with only a log line. Failures that no single change caused, such as a database outage, still send the whole batch. **Action:** none. If you replay the failed proposal topic, expect fewer, smaller messages.

- **(GMS / Lifecycle stages)** Lifecycle stage settings gain `userAssignable` (default `true`; set `false` for system-managed stages). `listLifecycleStages` takes an optional `entityType`, and `userAssignable` then reflects whether the stage can be assigned to that type. `EntityPrivileges.canEditLifecycleStage` tells clients whether the viewer may set a stage. Lifecycle stage changes on documents and glossary terms now appear in their change history under the new `LIFECYCLE` change category. **Action:** none.

- [#20246](https://github.com/datahub-project/datahub/pull/20246) **(Ingestion / SQL Server)** With `include_query_lineage: true`, the connector now emits a Query entity for every query executed in the ingestion time window (`start_time`/`end_time`), including read-only `SELECT` statements, with per-query execution counts. Queries appear on each table's **Queries** tab. Before this, only queries that wrote to a table were emitted. Execution counts now carry timestamps, so `include_usage_statistics` produces table usage that it previously skipped. Query history now also respects the recipe's scope: queries that only touch `#temp` tables, `temporary_tables_pattern` matches or tables excluded by `database_pattern` / `schema_pattern` / `table_pattern` are no longer emitted, and lineage is no longer written onto those tables. `max_queries_to_extract` applies per database. **Action:** none. Set `include_query_usage_statistics: false` to emit only lineage-producing queries as before.

- [#20544](https://github.com/datahub-project/datahub/pull/20544) **(Ingestion / dbt)** dbt tests that were given their own name in dbt (`name:`) now show that name as the assertion's title, so existing assertions for those tests get a new title on the next ingestion run. Tests with dbt's generated names keep their current title. A test's `description:` is shown as the assertion's note on servers that support assertion notes. **Action:** none.
- [#20549](https://github.com/datahub-project/datahub/pull/20549) **(CLI / Python SDK)** The GMS URL is now normalised on `DatahubClientConfig` itself, not only inside the REST emitter. On DataHub Cloud a bare instance hostname (`https://<tenant>.acryl.io`) is rewritten to the GMS URL (`https://<tenant>.acryl.io/gms`) wherever a client config is built: from `DATAHUB_GMS_URL`, from `~/.datahubenv`, or by constructing the config directly. Previously only requests sent through the emitter were normalised, so CLI commands that build Rest.li URLs by hand - `datahub ingest list-runs`, `datahub ingest rollback`, `get`, `put`, `timeline`, `migrate`, the `iceberg` commands - sent them to the frontend and failed with `404 Not Found` unless the URL already ended in `/gms`. Self-hosted URLs are unchanged apart from a trailing slash being dropped, which the REST emitter already did before sending; the Cloud rewrite applies only to hostnames containing `acryl.io`. `DatahubClientConfig.server` now reads back the normalised value. `fixup_gms_url` moved to `datahub.configuration.gms_url`; `datahub.cli.cli_utils.fixup_gms_url` still works.

- **(GMS / System Update / Search V3 indices)** Search V3 entity indices now go through the same zero-downtime path as V2. With `ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED=true`, the blocking system update creates each missing V3 index empty behind its alias, and a non-blocking step then fills it from the database one entity type at a time, checkpointing as it goes, so an interrupted run resumes where it stopped. Catch-up replays the writes that landed during the fill, and a later V3 mapping change is copied with `_reindex` and swapped like a V2 index. An index whose documents were written under a different document-id scheme is rebuilt into a fresh index and swapped in once the fill completes; an index that owned the convention name directly is first copied to a physical index the alias can be swapped back to; writes that land on the original during that copy reach the new index through catch-up, and the retained copy as well once the consumers have noticed the swap, through the rollback dual-write that repeats each replayed write, unless the copy is flagged as holding another scheme's ids. Whether the index a rebuild leaves behind keeps receiving rollback writes after the swap depends on its ids, and because no V3 index created before this version records a document-id scheme, the question arises on the first migration of every existing V3 index, not only when the hasher changes: an index that records another scheme, or that records none and whose sampled documents carry ids other than the running hasher's, or whose sample could not be read, receives none, since the running hasher's ids would sit next to the old ones, and a rollback to it returns to its pre-swap content; an index that records no scheme but whose sampled documents all carry the running hasher's ids, the common case for an index the current writer created, keeps receiving them. The sample is a hundred documents chosen at random, so a small minority written under another scheme can go unseen; rollback writes then sit beside those documents' old copies, which is the state the index was already in before the rebuild. Catch-up rebuilds each replayed entity from what primary storage holds and also removes from its document the aspects storage no longer has, reading the aspect names the documents carry with one request per five hundred entities, so an aspect removed while the fill was writing is dropped once the entity is replayed. Filled documents record the entity's creation time from its key aspect's row. Known limitation of the fill: an entity hard-deleted, or an aspect removed, during the few seconds in which the fill is writing the page that holds it can be written back by that page, since fill writes merge into the index and catch-up re-derives its window from storage, where a deletion leaves no row; the window is one page per entity, and, unless a later write of that entity lands in the catch-up window, the next write to that entity or the orphan consistency check repairs it. Each V3 index records on itself whether its migration, the fill and the catch-up that follows it, has finished, since the upgrade's own record of it belongs to the deploying version: a deploy that finds an index whose migration an earlier deploy left unfinished, in either half, rebuilds it into a fresh index, and the partial index it leaves behind receives no rollback writes. A non-blocking run that finds a fill left failed replays the indices that are ready, skips that one, and then reports failure, so the state is visible; the next blocking system update plans the fill again. Two settings tune the fill: `ELASTICSEARCH_BUILD_INDICES_MAX_BACKFILL_HOURS` (a wall-clock budget per run; `0`, the default, means no budget; a run that reaches it ends successfully with the fill still in progress and the next run continues it) and `ELASTICSEARCH_BUILD_INDICES_BACKFILL_BATCH_SIZE` (rows per page, default `5000`). Rollback dual-writes for a swapped V3 index now write the V3 document shape to the swapped-out index. Search V3 can also run on its own OpenSearch cluster (`ELASTICSEARCH_CLUSTERS_SECONDARY_URI` with `ELASTICSEARCH_COMPONENT_CLUSTER_SEARCH_V3=secondary`); the fill then populates it there.

- **(datahub-upgrade / LoadIndices)** `LoadIndices` reads the aspect table in bounded pages that keep each entity's aspects together, instead of one open result set, and accepts two more arguments: `v3BackfillMode` (`baseline`, the default, or `catchup`) and `skipConversionErrors` (`true` counts and skips an aspect that fails conversion instead of failing the run; off by default). See [LoadIndices](load-indices.md).

- [#20483](https://github.com/datahub-project/datahub/pull/20483) **(Ingestion / SAP Datasphere)** When the ingestion principal can see a space in the catalog but is not a member of it, the `dwaas-core` object listing returns HTTP 403 and the run now records a failure. This is intentional: a failed run suppresses stale-entity soft-deletion, so a space that cannot be listed never has its previously-ingested objects removed. The trade-off is that a persistent membership gap fails every run, and keeps stale-entity removal off for the whole pipeline, until it is resolved. **Action:** add the ingestion user/client as a member of the space in SAP Datasphere, or exclude the space with `space_pattern` if it is not meant to be ingested.

- **(Frontend / Domain icons)** The domain (and glossary) icon picker now saves Phosphor icons (`IconLibrary.PHOSPHOR`) instead of Material UI. Existing `displayProperties.icon` values with `iconLibrary: MATERIAL` keep working: the UI maps Material icon names to Phosphor equivalents at render time. New picks are stored as Phosphor component names with `style: regular`. **Action:** none; re-save an icon only if you want the stored library/name updated to Phosphor.
- [#20269](https://github.com/datahub-project/datahub/pull/20269) **(Ingestion / Profiling)** `profiling.limit`/`profiling.offset` and `profiling.use_sampling` are two different ways to keep a profiling run cheap on a big table, and they no longer combine. Sampling now takes precedence: where `use_sampling` is on — which is the default on BigQuery and Snowflake, the two sources that implement sampling — a table large enough to be sampled is sampled, and the `limit` or `offset` in your recipe is not applied to it. A limit reads the first rows the database happens to return, so the resulting statistics describe an arbitrary slice of the table; a sample is drawn at random and describes the whole table. Mixing them costs as much as sampling while giving you the weaker answer. `use_sampling` now defaults to off everywhere else, where it never did anything anyway. Alongside this, a limit is now applied on **Snowflake**, where it was previously accepted and then quietly ignored while the whole table was profiled. Each profile is now labelled from the bound that was actually applied to it, so it no longer claims a limit that was never applied — on the sources that cannot apply one (everything other than BigQuery and Snowflake) the profile says it covered the full table, which is what happened. Wherever a `limit` or `offset` you asked for was not applied, the run now reports a warning naming the assets affected, instead of silently producing a mislabelled profile. The SQL profiler declines an `offset` set without a `limit` and warns: skipping rows without bounding them scans more than leaving it unset, not less. `profiling.limit` must now be a positive whole number and `profiling.offset` a non-negative one, both checked when the recipe is read rather than failing against the database mid-run — `limit: 0` used to be accepted and then quietly profile the whole table. **Action:** if you rely on `profiling.limit` or `profiling.offset` today on BigQuery or Snowflake, add `use_sampling: false` to the same `profiling` block to keep them in effect; otherwise prefer `sample_size`, which gives statistics you can trust. **Dremio** no longer appends `profiling.limit`/`profiling.offset` to its profiling query at all. That query is a single-row aggregate, so a limit bounded that row rather than the scan — it never reduced what Dremio read — and an offset skipped the only row there was, producing an empty profile. Neither option was ever usable there, and neither is listed for Dremio any more; if your recipe still sets one, the run now warns once instead of ignoring it silently.

- [#20213](https://github.com/datahub-project/datahub/pull/20213) **(GMS / Search V3 keyword ranking)** With Search V3 keyword reads on (`ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED=true`, or the V2 indices turned off), keyword search runs a new query, the Stage 1 query that DataHub Cloud runs as Search V2.5, and returns different results than the V2 query. This covers full-text search, structured (`/q`) queries, scroll, lineage search and browse with a query. Outside structured (`/q`) queries, which keep their boolean logic, terms are matched with OR instead of AND, short typos are tolerated (one edit for words of 5-6 characters, two for longer words), a synonym from the default synonym file that writes the same name another way (`stg` / `staging`, not `glue` / `athena`) also matches exact names unless the query is quoted, and a single word of 5 or more characters also matches inside names and titles (`*word*`). Search operators (`-`, `+`, `|`, parentheses, `~`, `*`) are treated as plain text, so `logging -snowflake` also matches `snowflake`; use a structured query (`/q`) for boolean logic. Exact name matches rank above all partial matches, and the best matching field sets an entity's score instead of every matching field adding to it. A URN or a storage path (`s3://`, `gs://`, `hdfs://`) is matched on the identity fields and, as on V2, by an all-terms query over every field searched by default, which also finds entities that reference the URN. A custom search configuration's `boolQuery` wraps the new query: its `should` clauses only add to the score. Prefix matching covers only those identity fields, so `custom` no longer finds a `customer_id` column. With the default search configuration, a quoted query matches the name, title, qualified name, id and URN fields, and the description only for 4 or more words, without typos or matches inside names. To stay within OpenSearch's default limit of 1024 clauses (`indices.query.bool.max_clause_count`), a long query keeps only the words that fit (about 16 on datasets), a single word with more parts than that, such as a deep dotted path, keeps only its leading parts, and its typo tolerance narrows as it grows: short queries keep it in full, and queries of about 10 or more words on datasets are matched without it. The same query serves scroll requests (`scrollAcrossEntities`, the Python SDK's `get_urns_by_filter`, `datahub delete --query`), so a query there can select many more entities than before, even a single word: words are matched with OR, words of 5 or more characters also match words one or two edits away, a single word also matches inside names, and the parts of an identifier such as `temp_table` match separately. `datahub delete --query` prints the number of matches and asks before deleting unless `--force` is set. **Action:** none for V2 keyword reads, which are unchanged. With V3 keyword reads on, check the match count of scripted scroll or delete queries, and leave `search.allow_expensive_queries` at its default of `true`: when it is `false`, the search engine rejects the new query's fuzzy and wildcard clauses. To go back to the V2 query, turn V3 keyword reads off; a deployment that turned the V2 indices off must turn them on again and rebuild them first.

- [#20216](https://github.com/datahub-project/datahub/pull/20216) **(GMS / Search V3 light-first search)** With Search V3 keyword reads on, a full-text search sorted by relevance first runs a light query without the fuzzy, wildcard and synonym-priority clauses, and runs the full query only when the light query matches nothing. The response always comes from one of the two queries: its results, total and facets all count the matches of the query that served it, so a total can be smaller than the full query's. A single word of ASCII letters, digits, `_` and `-`, or a dotted name, searches only the name and identity fields (name, title, qualified name, id, display name, URN) on the light query (any other word, such as an email address, searches every field like a query of several words), so when any entity's name matches, entities that hold the word only in a description, an edited name, a column or another field are not returned. A word made of parts joined by `_` or `-` is a light match where a name holds any one of its parts, so a column name such as `customer_order_line_items` returns the entities whose names hold `customer`, `order`, `line` or `items`, and nothing when no name holds a part, since it has 4 or more parts (DataHub Cloud recovers column matches with a separate query that OSS does not have); queries of several words search the analyzed text of every field except glossary term definitions and a few rarely useful fields (`ldap`, `flowId`, `jobId`, `cluster`), and not URN-valued fields such as tags, glossary terms and domains, or keyword fields such as email addresses. A word that mixes letters and digits without `_` or `-`, such as `orders2017`, is a light match only where a name holds it whole or holds all of its parts. The ID and long-name stops apply after the light query, so an ID held only in a description or custom property also returns nothing when no name holds one of its parts, and one held only in a keyword field such as an email address returns nothing when the light query finds nothing. Facet counts, including the filter dropdowns and the browse sidebar, come from searches that the light query serves like the results page, while browse folders always come from the full query, so a sidebar count can be lower than the sum of its folders. A Column Name filter runs the full query directly. A search result download uses scroll, which runs the full query, so it can hold more rows than the search showed. When the light query finds nothing, the full query is not run for a query without spaces that holds 6 or more consecutive digits (an ID or hash) or has 4 or more parts separated by `_`, `-`, `.`, `/` or `:` (a long name). Searches sorted by another field, quoted, structured (`/q`) and URN or path queries, and scroll requests, run the full query directly. Explain (`/explainSearchQuery` and the `includeExplain` search flag) explains the query that served the search; `/explainSearchQuery` decides on the explained entity type alone, and explains the full query for a scroll id or keep-alive, or a size of 0, since those searches never run the light query. Lineage searches with a query use the light query too; above 50,000 relationships they search in batches, and each batch picks its own query. **Action:** none; V2 keyword reads are unchanged.

- [#19955](https://github.com/datahub-project/datahub/pull/19955) **(Ingestion / ClickHouse)** ClickHouse query-log ingestion now uses the tables and columns resolved by `system.query_log` for SELECT usage and deduplicates repeated query shapes before aggregation. Runs with `include_usage_statistics` enabled may report different usage totals and field counts. Runs with `include_query_log_lineage` enabled may report different lineage edges. Filtered objects, resolved columns, and repeated executions are now handled more accurately. **Action:** none. No recipe changes are required.

- [#20222](https://github.com/datahub-project/datahub/pull/20222) **(Ingestion / ClickHouse)** A new `include_config_file_dictionaries` option (off by default) ingests dictionaries defined in ClickHouse server config files (XML or YAML) as datasets, so `dictGet` lineage points at the real dictionary instead of a placeholder. It needs two extra grants for the DataHub user: `SELECT ON system.dictionaries` and `SHOW DICTIONARIES ON *.*`. With the option on, a failed read of `system.dictionaries` fails the run. **Action:** none. To use it, grant both and set `include_config_file_dictionaries: true`.

- [#20164](https://github.com/datahub-project/datahub/pull/20164) **(Ingestion / datahub-documents)** The source's skip check now hashes the embedding provider and model resolved from the server, not the recipe's local `embedding` block. Recipes without a local block (the default) previously skipped documents hashed while semantic search was off as unchanged after it was turned on, and never re-embedded after a server-side model change. A failed lookup of the server's embedding config now fails the run, instead of silently skipping embedding. **Action:** none. After upgrading the CLI, deployments with semantic search enabled re-embed every document once.

- **(GMS / search)** Existing Data Product membership is now backfilled into the asset-side `dataProducts` search field by `ResyncDataProductAssetsStep`. The previous path (re-UPSERT `dataProductProperties` via `MigrateAspects` / `REPROCESS_DATA_PRODUCT_ASSETS`, introduced in v1.7.0) was a no-op: GMS suppresses MCLs for identical payloads, so `DataProductAssetsSideEffect` never wrote member assets and the Data Product search filter stayed empty for pre-existing memberships. The step now reads stored properties, synthesizes RESTATE items, and applies `DataProductAssetsSideEffect` directly. It is enabled by default (`BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_ENABLED=true`) and skips once its versioned upgrade marker has SUCCEEDED; `REPROCESS_DATA_PRODUCT_ASSETS=true` forces a re-run. **Action:** none — the next system update writes the missing aspect. New env vars: `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_ENABLED`, `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_DELAY_MS`, `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_LIMIT`.

- **(GMS / Hard delete)** New setting `RELIABLE_HARD_DELETE_ENABLED` (`featureFlags.reliableHardDelete`, off by default). With it on, a whole-entity hard delete deletes only what existed when the request arrived: if an aspect was written in between, the entity stays with that newer data. This applies to the Rest.li `delete` action without an aspect name, the OpenAPI v3 and v2 `DELETE .../entity/{entityName}/{urn}` without `aspects` or `clear`, the typed OpenAPI v2 entity delete (`DELETE /openapi/v2/entity/{entity}/{urn}`), the deprecated OpenAPI v1 `DELETE /openapi/entities/v1/` with `soft=false` (which captures every listed entity before deleting any), and hard deletes GMS makes through its entity client (the GraphQL delete mutations). Responses are unchanged, except that a hard delete written to while it runs now fails with a message to try the delete again instead of returning success; reference cleanup found through the graph (tags, glossary terms, domains, owners and similar), where a caller does it, also no longer overwrites a concurrent edit to the referencing aspect; the search-based cleanup of a deleted structured property also rewrites a form's `formInfo` only if it has not changed since it was read, trying again up to `ENTITY_SERVICE_DELETE_REFERENCE_WRITE_LIMIT` times (`entityService.deleteReferenceWriteLimit`, default 3); giving up on that form is logged and counted as an error while the delete carries on. The search-based cleanup of a deleted form likewise rewrites each asset's `forms` aspect only if it has not changed since it was read, with the same retries, so a form completed or assigned to that asset meanwhile is kept; giving up on that asset, after one more try at the end of the cleanup, is logged and counted as an error, the cleanup goes on with the other assets, and the delete then fails (see [Hard delete: deleting a form can fail on assets that keep it](#hard-delete-deleting-a-form-can-fail-on-assets-that-keep-it-22465)). The search-based cleanup also deletes an asset that existed only for the deleted entity only up to what it held when its cleanup started; deleting a native group likewise removes it from each member's group list only if that list has not changed since it was read, so a group added to a member meanwhile is kept (a member that keeps changing past the limit is left as it is and counted, not reported as a failure). On Cassandra the bound is best-effort (rows are not locked); elsewhere an aspect created for the first time while the delete runs is kept, and the delete then fails as above. The typed OpenAPI v2 aspect delete (`.../{urn}/{aspect}`) first deletes that aspect as before, unbounded; only the whole-entity delete that follows is bounded. Time-series data is deleted as before (the Rest.li `delete` action still removes it up to `endTimeMillis`, or all of it without one). Set `RELIABLE_HARD_DELETE_ENABLED=false` for the previous behavior. **Action:** none.

- **(Frontend / Access logging)** Every response that `datahub-frontend` proxies to GMS now carries an `X-DH-JTI` response header holding the `jti` (JWT ID) claim of the access token or UI session token that made the request. The value is a random UUID that identifies the token; it cannot be used to authenticate, and the caller already holds the token it was read from. A reverse proxy or service mesh in front of the frontend can log it to attribute requests to a specific token, and may strip it before responding to clients. Requests that carry no JWT bearer token do not get the header. **Action:** none.

- [#19430](https://github.com/datahub-project/datahub/pull/19430) **(Ingestion / BigQuery)** Date-suffixed tables that sit beside an un-suffixed table of the same name — `my_table` next to `my_table_20251120` and `my_table_20251121` — are no longer treated as shards of `my_table`. A genuine sharded set has no un-suffixed member, so when one exists the dated tables are separate physical tables (a dated copy, a backup) rather than shards. Previously all of them collapsed onto the base table's URN, and whichever happened to be written last overwrote the real table's schema and profile, so row counts and column counts could be wildly wrong and could change between runs with no other change. With the default `enable_legacy_sharded_table_support: true` the dated tables are now skipped, reported as a `Date-suffixed tables skipped` warning naming the base table, and counted one per table in the new `num_sharded_tables_shadowed_by_base_table` report field; with `enable_legacy_sharded_table_support: false` they keep a distinct `_yyyymmdd` URN and are ingested as before. Genuine sharded sets are unaffected either way — each set still collapses to one dataset built from its newest shard, at `proj.ds.foo` with the default and at `proj.ds.foo_yyyymmdd` when the flag is disabled, exactly as each does today. **Action:** none — the affected base tables get correct stats on the next run. Rename the dated copies, or set `enable_legacy_sharded_table_support: false`, if you want them ingested as their own datasets.

- [#19957](https://github.com/datahub-project/datahub/pull/19957) **(System Update / Usage events)** On deployments where the first usage event was written before the usage event index template existed, `<prefix>datahub_usage_event` is a plain index whose `type` field is mapped as text, which makes audit event search return 500 and leaves analytics charts that filter by event type empty. System update now moves such an index onto the layout the template defines (a data stream on Elasticsearch, a rollover alias over `<prefix>datahub_usage_event-000001` on OpenSearch). It clones the index to `<prefix>legacy_datahub_usage_event_<timestamp>`, recreates the usage event index once the clone holds every event, copies the events back, and deletes the clone when the copy accounts for all of them. Usage events sent during the few seconds the old index is write-blocked are dropped, analytics history is incomplete until the copy finishes, and on Elasticsearch events with no timestamp at all are dropped. System update waits up to 5 minutes for the copy and checks on it again on its next run; a copy that was interrupted is started again as long as the index has not rolled over since. If the copy reports failures, system update logs the first one and keeps the clone without copying it again, since a second copy can duplicate events once the index has rolled over; copy the remaining events into `<prefix>datahub_usage_event` yourself (`op_type: create`), then delete the clone. If the old index is gone but a copy cannot be started, system update fails so its retries start it; a copy still running after the wait is checked again on the next run. Only one system update migrates at a time: it holds `<prefix>legacy_datahub_usage_event_lease` while it moves the old index aside and starts the copies, and takes over a lease older than 30 minutes. Cases that need you (a copy that reports failures, an index that rolled over since an unfinished copy, a write block that cannot be lifted, or credentials that may not use the lease or the tasks API) are logged and counted on the Micrometer counter `datahub.system_update.legacy_usage_event_migration` with `outcome=manual_recovery`; `outcome=skipped` counts runs that left the migration to another system update. System update needs to create and delete `<prefix>legacy_datahub_usage_event_*` indices and to use the tasks API. Deployments whose usage event index was created from the template are unaffected. **Action:** before upgrading an affected deployment, make sure the search cluster has free disk space of about the size of that index, which the copy needs until the clone is deleted. Set `SKIP_LEGACY_USAGE_EVENT_INDEX_MIGRATION=true` on the system update job to postpone the migration; if a system update was interrupted mid-migration, the old index can be left write-blocked and its lease held; the next system update waits up to 11 minutes for that run's clone or lease to go stale, then migrates or lifts the block itself, and a system update once the lease is 30 minutes old takes it over and migrates. To skip that wait, lift the block with `PUT <prefix>datahub_usage_event/_settings {"index.blocks.write": false}` and, once no system update is running, delete `<prefix>legacy_datahub_usage_event_lease` before postponing. On OpenSearch the usage event step of an affected deployment fails until its index is migrated, as it did before this change; `SKIP_CREATE_USAGE_EVENT_INDICES_STEP=true` skips that step entirely, and deployments that set it to get past that failure need to unset it for the migration to run.

- [#20123](https://github.com/datahub-project/datahub/pull/20123) **(API entity)** API signatures can reference datasets. The `apiSignature` aspect on the API entity gained `inputDatasetEdges` and `outputDatasetEdges`, so an API's input and output schema can point at Dataset entities that already model the payload (for example protobuf messages ingested as datasets) instead of repeating the schema inline. The edges are lineage relationships (`Consumes` / `Produces`), so request dataset → API → response dataset renders in the lineage graph and the API's Signature tab links to the datasets. The Python `Api` helper and `datahub api register` accept `input_datasets` / `output_datasets` (`--input-dataset` / `--output-dataset`). Additive; existing inline signatures are unchanged.

- **(Frontend / health and proxy backpressure)** The Play frontend caps concurrent requests that wait on an upstream (`DATAHUB_FRONTEND_PROXY_MAX_IN_FLIGHT`, default 1024, the same as Pekko HTTP `max-connections`). GMS (`/api`, `/openapi`), login and signup, SSO, and in-flight OTEL forwards share that one budget. Browser trace export also keeps its own cap of 100, so a collector storm returns 503 before it can use the rest of that budget. Above the cap, those requests return **503** with `Retry-After: 1` instead of holding a Play connection until the upstream responds (GMS proxy waits up to 120s). The management listener (`MANAGEMENT_SERVER_PORT`, default 4319) serves `GET /health/live` (200 while the process can answer) and `GET /health/ready` (503 while starting, shutting down, or while in-flight upstream calls are above 90% of the cap; ready again at or below 70%). Those two probes are counted on `frontend_management_health_inflight`. They are not part of Play's `play_http_requests_inflight`, which still counts `/admin` and `/health` on port 9002. Docker `HEALTHCHECK` uses `/health/live`. `GET /admin` and `GET /health` on port 9002 still respond, and are deprecated for health checks (see Deprecations). **Action:** none for current Helm charts, which still probe `/admin` on 9002. Point liveness at `/health/live` and readiness at `/health/ready` on port 4319 when the chart is updated, and move any other `/admin` monitor off that path before the route is removed. Clients that send large bursts through the frontend may see 503 until in-flight calls drain; raise `DATAHUB_FRONTEND_PROXY_MAX_IN_FLIGHT` if 1024 is too low.

- [#19973](https://github.com/datahub-project/datahub/pull/19973) **(Ingestion / dbt)** When `target_platform_instance` is set, a target-platform sibling entity the warehouse connector has not ingested (a stub dbt creates for a table the warehouse connector skips, for example one excluded by its `deny` pattern) is now given the `container` of an ingested table in the same database and schema, in addition to its browse path. Those entities previously sat directly under the platform instance; they now appear inside the real database/schema folder, are counted in that container's contents, and are matched by container-scoped search filters. Nothing is created: where the warehouse connector has ingested nothing from a schema the entity simply stays under the platform instance, and where tables the manifest places in one schema turn out to be in different containers it stays there too and a warning is reported. **Action:** none required — this takes effect on the next dbt run for recipes with `target_platform_instance` set, and is covered by the existing `emit_target_platform_instance_aspects` flag if you need to turn it off.

- **(Ingestion / dbt)** dbt semantic models and metrics can now be described with first-class `semanticModel` and `metric` entities, controlled by the new `emit_semantic_model_entities` setting. When it is on, the connector emits one `semanticModel` per dbt project holding the join relationships MetricFlow derives from matching entity names, one `metric` per measure with `create_metric: true` and per top-level `metrics:` entry, and adds semantic field annotations plus a link to the parent semantic model **onto the datasets the connector already emits**. Nothing existing changes: the dataset urns, their `datasetProperties`, schema, subtype, tags, owners and lineage are all exactly as before, so there is nothing to migrate and no re-ingest needed to keep what you have. The setting is three-valued: left unset it follows the server, turning on against DataHub Cloud new enough to register these entity types with the Metrics feature enabled, and staying off on OSS, older Cloud, and runs with no server connection (for example a file sink); `true` asks for it and is refused with a reason in the ingestion report where the server cannot accept it; `false` keeps the old behavior. The new entities are keyed by dbt project name, read from `manifest.metadata.project_name` for dbt Core and from the semantic models' package name for dbt Cloud - set `semantic_model_project_name` to pin it, since it is part of their identity. **Action:** none. To keep a DataHub Cloud run emitting only the datasets, set `emit_semantic_model_entities: false`.

- #20017 **(Sigma ingestion)** Sigma chart columns gain column lineage in three cases that previously pointed to themselves: a column computed only from other columns of the same chart and parameters (for example `Sum([Amount])`) now inherits their upstreams; a reference through a Data Model join (`[Join Element/Joined Table/Column]`) now resolves to the joined table's column when every named table is one the join element's lineage lists as a source and is an element of the same Data Model (a join against a warehouse table or another Data Model stays unresolved, and so does a relationship reference unless it shares a joined table's name); and a reference to a Data Model element the workbook loads, but that Sigma does not list as the chart's upstream, resolves when exactly one element of that name has the column, no other loaded Data Model could hold a same-named element with that column, and the chart has no source of that name (dataset, warehouse table, pivot table or input table). A join edge is column-level only: the chart's entity-level inputs already include the join element. A loaded-Data-Model edge also adds that element to the chart's entity-level inputs. The loaded-Data-Model lookup runs only for charts whose own lineage Sigma returned in full, and whose Sigma Dataset sources have known warehouse tables. Both Data Model lookups need `ingest_data_models` (on by default); with it off they add no edges. **Action:** none. Expect column-lineage counts on Sigma charts to rise on the next run.

- #20000 **(Sigma ingestion)** A chart column's formula reference to another chart or a Data Model element now becomes column lineage only when that upstream has the referenced column; references to upstreams whose columns are unknown are unchanged. References to columns the upstream does not have no longer produce lineage edges, and a three-part reference such as `[Element/Relationship/Column]` resolves only when the upstream's known columns include the rest as one column name (for example a column named `Rev/Cost`); a column whose formula has no other resolvable reference points to itself instead. Element names now match case-insensitively, as Sigma does, so some references that were skipped now resolve, including to warehouse tables. The `chart_input_fields_case_mismatch` report counter now counts only references that match several names differing only in case. **Action:** none. Expect column-lineage counts on Sigma charts to change on the next run, mostly dropping as incorrect edges are removed.

- **(GMS / Metrics)** Metrics & Semantic Models are now enabled by default (`METRICS_ENABLED=true`) from DataHub Core **v1.8.0** and DataHub Cloud **2.3.0**. The **Metrics** item appears in the left navigation sidebar with a Beta badge, and `/metrics` is available without setting an env var. Set `METRICS_ENABLED=false` on GMS to hide the feature. Existing Snowflake `Semantic View` datasets are unchanged; see the [migration FAQ](../features/feature-guides/metrics-and-semantic-models.md#faq) if you need to move them to the new model.

- **(Ingestion / BigQuery linked datasets)** With `include_linked_dataset_lineage: true` and `include_schema_metadata: false`, the lineage recipe now emits `upstreamLineage` COPY edges for linked datasets with no recipe change. A linked dataset's views and snapshots are now filtered by `view_pattern` and `table_snapshot_pattern` instead of `table_pattern`; `table_snapshot_pattern` defaults to allow all with no `table_pattern` fallback, so a narrow `table_pattern` alone no longer excludes a linked dataset's snapshots.

- #19837 **(GMS / Search V3 document embeddings on OpenSearch)** Enabling semantic search for `document` after Search V3 has already created `documentindex_v3` is not an in-place mapping update. OpenSearch k-NN 2.19+ treats `index.knn` as final, so adding `knn_vector` while that setting is false is rejected. Enable semantic search for `document` **before or together with** Search V3 write so the index is created with `index.knn: true`. If the V3 document index already exists without it, set `ELASTICSEARCH_INDEX_BUILDER_SETTINGS_REINDEX=true` and run system-update (or recreate `documentindex_v3`). Elasticsearch uses field-level `dense_vector` and does not need `index.knn`. **Action:** none for new OpenSearch deploys that turn on document semantic with Search V3; existing `documentindex_v3` on OpenSearch needs a settings reindex as above.

- #19715 **(Ingestion / LookML remote dependencies)** The LookML source now reads `remote_dependency` and `local_dependency` entries declared in `manifest.lkml`; a key-name bug previously left both lists empty. `remote_dependency` entries are cloned from a URL any LookML committer can change, so the executor now makes outbound `git clone` calls it did not make before. `local_dependency` entries are local project references and are not cloned, but those local projects are now traversed, so LookML `constant:` values defined in their manifests now resolve where they did not before. If your views reference such a constant in `sql_table_name`, the upstream dataset URN for those views changes on this upgrade (previously the constant stayed unresolved and logged a "LookML constant not found" warning), which moves the affected lineage. Each URL is validated first: only `https` and SSH Git URLs are allowed, and loopback, link-local, and cloud-metadata hosts are always rejected; anything else is skipped with a warning. The optional `remote_dependency_domain_pattern` (an `AllowDenyPattern`, default allow-all) restricts which hosts may be cloned. **Action:** if your `manifest.lkml` declares `remote_dependency` URLs, set `remote_dependency_domain_pattern` to the hosts you expect. The default denylist covers only loopback, link-local, and cloud-metadata addresses, so internal or private-network hosts stay reachable; and because git re-resolves the host at clone time, restricting executor network egress to your expected hosts (not the allowlist alone) is what closes DNS rebinding.

- [#20219](https://github.com/datahub-project/datahub/pull/20219) **(GMS / Search V3 hybrid search)** Full-text search on Search V3 can now rerank documents with their vectors. Set `ELASTICSEARCH_ENTITY_INDEX_V3_HYBRID_READ_ENABLED=true`, which requires V3 keyword reads, `ELASTICSEARCH_ENTITY_INDEX_V3_SEMANTIC_READ_ENABLED=true`, semantic search with an embedding provider, and a mapping for the active embedding model with a positive `vectorDimension` and a cosine, L2 or inner-product `spaceType`. The Search V3 cluster needs OpenSearch 3.5+ or Elasticsearch 8.18+, and DataHub refuses to start on older OpenSearch. Among the first 100 keyword results of a search sorted by relevance, entity types that have vectors (`document` by default) are reordered by a combined keyword and vector score among the positions they already hold, and every other result keeps its keyword position. Totals and facets do not change. A search makes one query embedding call when its first 100 keyword results include a document, and repeats of a query within a minute reuse it. **Action:** none; the flag is off by default, and DataHub refuses to start with it on unless those requirements are met.

- #19934 **(GMS / Search V3 semantic reads)** Semantic search can now be served from the Search V3 document index. Set `ELASTICSEARCH_ENTITY_INDEX_V3_SEMANTIC_READ_ENABLED=true` (requires `ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED=true`) once the V3 document index holds your document embeddings (documents embedded before V3 writes were on need a re-index into V3 or a re-embed); it is independent of `ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED`. Only entity types with their own V3 index and embeddings are searched (`document` by default). The flag needs OpenSearch 3.5+ or Elasticsearch 8.18+ on the Search V3 cluster; DataHub services given it (GMS, and system-update or the consumers if they share the setting) refuse to start on older OpenSearch. **Action:** none; semantic search keeps reading the existing semantic indices until you set the flag.

- #19930 **(Ingestion / MSSQL dataJob lineage)** Five changes to how stored-procedure lineage is written.

  - With `incremental_lineage: true`, `dataJobInputOutput` is emitted as a **patch** instead of a full upsert, so lineage a user added by hand survives re-ingestion. A patch only adds, so stale auto-detected lineage is no longer pruned. It writes the `*Edges` fields rather than the deprecated plain arrays, and entries left in those arrays by earlier runs persist, because the server-side patch template cannot reach them. If ingestion parses the same upstream a user added, the edge loses its UI stamps and stops being reported as manually added; the lineage itself is unaffected. A SQL Agent job step's lineage aspect is always empty, so it is now dropped rather than re-stated as an empty upsert.
  - Regardless of the flag, a procedure's lineage aspect is kept when it carries lineage in any field rather than only in the dataset arrays, so a body that just calls other procedures keeps its `inputDatajobs`. Such a procedure emitted no lineage aspect before; see Breaking Changes for the effect on the default setting.
  - Regardless of the flag, a stored procedure that cannot be processed no longer aborts the rest of its schema. It is still reported as a failure, so stale-entity soft-deletion stays suppressed for that run. A procedure whose catalogue dependency query fails keeps its other metadata but loses its dependency properties, including values ingested by earlier runs, because `dataJobInfo` is a full upsert.
  - Regardless of the flag, column lineage remapped from a table alias to several real tables is emitted as one entry per downstream instead of one entry with several. The server keys a patch on a single downstream and rejects the multi-downstream shape.
  - Regardless of the flag, a call to a procedure this run did not ingest is dropped rather than emitted as lineage. That covers SQL Server built-ins such as `sp_rename` and `msdb.dbo.sp_send_dbmail`, which otherwise resolved to a `dataJob` URN nothing creates, and procedures excluded by `procedure_pattern`. A genuine call into a database excluded by `database_pattern` is dropped with them.

  **Action:** none on the default `incremental_lineage: false` -- procedure-to-procedure lineage appears without it.

  If the flag is already on (it is shared with view and query lineage, so it may be on for unrelated reasons), procedure lineage switches to patch mode on upgrade. A multi-downstream column-lineage entry stored by an earlier run then makes **every** later patch to that `dataJob` fail, with the sink reporting `Patching not supported on fine grained lineages with not exactly one downstream`. The run is marked failed and its stateful-ingestion checkpoint is not committed, so this repeats until the stored entry is rewritten. To rewrite it, run ingestion once with the flag off. That run upserts every procedure that has lineage, not only the affected ones, so it clears lineage added by hand on any of them; in practice only edges added since the last run are at risk, because MSSQL upserted procedure lineage on every run before this release, with call-only procedures the exception.

  Either way, lineage from earlier runs remains in the plain arrays; the UI's lineage removal clears both and can be used if the duplication matters.

- **(GMS / Split search clusters)** You can optionally send Search V2, Search V3, semantic, graph, timeseries, system-metadata, and usage traffic to named Elasticsearch/OpenSearch clusters. Routing defaults to `primary`; unknown cluster names fail at startup. Each cluster's shim auto-detect / `engineType` is independent of primary. Existing ES health routes (`/check/ready`, `/debug/ready`, `/check/elastic`, `/debug/elastic`, `/health/detailed`) now require every unique configured cluster to pass a search probe instead of `GET /_cluster/health`. The probe runs a size-0 search against one DataHub index per cluster, so it needs only read access to that index, not the `cluster:monitor/health` permission that restricted roles lack. A cluster passes when that index's shards all respond and the search does not time out. Because the check looks only at that index, a cluster can pass while its overall status is RED for other indices, and a failed shard on that index fails the check. **Action:** none required. If you relied on these routes to detect a RED cluster, monitor cluster status separately. Probes are still cached (`HEALTH_CHECK_CACHE_DURATION_SECONDS`, default 5s). `/health` is unchanged (bootstrap only). Index names default to `INDEX_PREFIX` on every cluster; a non-blank `ELASTICSEARCH_CLUSTERS_*_INDEX_PREFIX` is used for **reads and writes** of families on that cluster. Blank overlay still inherits `INDEX_PREFIX` (or a custom `IndexPrefixResolver`). Single-cluster deploys need no new config. See the cluster and `ELASTICSEARCH_COMPONENT_CLUSTER_*` tables in [environment variables](../deploy/environment-vars.md).

- #19162 **(Ingestion / Hex)** The Hex source's `queriedTables` lineage path now builds upstream dataset URNs through the same schema resolver as the SQL-cell path. Tier-1 and Tier-2 URNs agree by construction, so column lineage is no longer dropped on case mismatches with a Snowflake warehouse ingested using `convert_urns_to_lowercase: true`. BigQuery date-shard suffixes (`events_20240101` → `events_yyyymmdd`) are also folded. **Known limitation and action:** the resolver dialect-normalizes the `tableName` before probing DataHub, so on case-folding dialects (mssql, postgres, redshift) the author casing is lost before the probe runs. Snowflake and BigQuery are unaffected — Snowflake defaults to lowercase, BigQuery preserves case through the resolver. For mssql/postgres/redshift warehouses ingested with their source defaults (which preserve case), the Hex tier-1 edge is emitted lowercased (`mydb.dbo.orders`) while the warehouse URN kept its author casing (`MyDb.dbo.Orders`) — the edge dangles, and re-ingesting the warehouse does not fix it. There is no per-connection override yet; re-ingest the warehouse with `convert_urns_to_lowercase: true` to align them. The report exposes `queried_tables_unresolved_in_datahub` (count) and `queried_tables_unresolved_sample` (URNs) so the miss is diagnosable when `datahub-api` is configured (without it the counter stays at 0); `Column lineage dropped` warnings also fire when the SQL-cell URNs disagree with the tier-1 result.

- **(Ingestion / S3 lineage)** S3 dataset URNs that the Snowflake, Glue, Athena, Unity Catalog and SageMaker connectors build for lineage, and the Azure Blob Storage URNs for Snowflake external stages, now encode `(`, `)` and `,` in the path, the same way the S3 source already does: `folder(1)` becomes `folder%281%29`. Before, one such path made a Snowflake run fail and lose all of its lineage, Athena runs on non-Glue catalogs reported a lineage failure, and S3 datasets that Glue creates with `glue_storage_lineage_direction: downstream` were skipped by a server with strict URN validation. Paths without these characters are unchanged. Where an earlier run stored the unencoded form (a server with `STRICT_URN_VALIDATION_ENABLED=false`, or a lineage reference), the next run points lineage at the encoded dataset instead. With `incremental_lineage: true` the old edge stays next to the new one. An S3 dataset that Glue created with `glue_storage_lineage_direction: downstream` is soft-deleted by stateful ingestion, and descriptions, tags or owners added to it in the UI stay on that hidden dataset; with stateful ingestion off it remains as a duplicate. A dataset with no display name shows the encoded name in the UI. **Action:** none for most deployments. If you use `incremental_lineage: true` or Glue `downstream` storage lineage on such paths, remove the old edge or dataset and re-apply any manual edits to the new one.

### Environment Variables

- `SKIP_LEGACY_USAGE_EVENT_INDEX_MIGRATION` (default `false`) — Skip moving a usage event index that predates its index template onto the template layout during system update. See Other Notable Changes above and [Environment Variables](../deploy/environment-vars.md).

## v1.8.0

Requirements:

- CLI / Python SDK: 1.7.0.14
- Helm Chart: 1.1.8

### Breaking Changes

- [#19873](https://github.com/datahub-project/datahub/pull/19873) **(Ingestion / Actions / Kafka OAuth)** `confluent-kafka` is now 2.15.1. Since 2.13, the Kafka client reads the second value returned by an `oauth_cb` callback as an absolute expiry time in epoch seconds, not as a lifetime. A custom callback that returns a lifetime such as `3600` now produces a token that looks already expired, and the client waits about 10 seconds and then fails to connect. The bundled AWS MSK IAM callback already returns an absolute time and is not affected. **Action:** if a recipe or the actions pod sets `oauth_cb` to your own function, return `time.time() + lifetime_seconds` as the expiry instead of the lifetime.

- [#20312](https://github.com/datahub-project/datahub/pull/20312) **(Authorization)** When a write gives an existing entity its first domains (for example, an ingestion run that attaches a domain to a container it created earlier), metadata policies are now evaluated against the entity's stored platform instance, container, tags, glossary terms and structured properties together with the proposed domains. Previously those fields could read as empty for that request, so a policy filtered on one of them could deny a write it should allow (`EQUALS`) or allow a write it should deny (`NOT_EQUALS`); this applied to every aspect of that entity in the same request. Policies whose actors are resource owners were not affected. Custom authorizer plugins that use the request's resolved-spec cache now see the entity's stored fields during these writes and no longer see the proposed domains, which matches plugins that do not use the cache. **Action:** review metadata policies that combine Edit Entity or Create Entity with a `NOT_EQUALS` filter on platform instance, container, tag, glossary term or structured property; writes they let through when an entity received its first domains are now denied.

- [#20278](https://github.com/datahub-project/datahub/pull/20278) **(Authorization / Documents)** The default Editor role no longer has the **Manage Documents** privilege. Editors can still create, edit, and move documents, but can only delete documents they own. A new default policy lets document owners delete their own documents. **Action:** if Editors need to delete any document, add **Manage Documents** or **Delete** for documents to a policy for the Editor role.

- [#19931](https://github.com/datahub-project/datahub/pull/19931) **(GMS / all APIs)** The `corpUserCredentials` aspect on `corpuser` entities, which stores native users' password hashes, encrypted salts and password-reset tokens, now requires the **Manage User Credentials** platform privilege to read. Previously any authenticated user could read it through the GraphQL `aspects` field, OpenAPI (`/openapi/v1`, `/v2`, `/v3` entity and aspect reads) and Rest.li (`/entitiesV2`, `/entitiesVersionedV2`, `/aspects`), because read authorization was enforced per entity and `corpuser` is viewable by everyone. Requests for the aspect alone now return 403 (or an empty list in GraphQL); whole-entity reads succeed with the aspect omitted. Admins hold this privilege by default. **Action:** none unless an integration reads this aspect with a non-admin token, in which case grant that token's user **Manage User Credentials**.

- **(GMS / GraphQL patchEntity)** `patchEntity` and `patchEntities` now take the entity type used for authorization from the target URN rather than from the optional `entityType` argument. A request whose `entityType` disagrees with the URN, or whose URN cannot be parsed, is rejected as unauthorized instead of being checked as the claimed type. Previously a grant scoped to one entity type could be matched against a URN of a different type by supplying the wrong `entityType`. **Action:** none for clients that omit `entityType` or pass the URN's actual type; fix any client that passes a mismatched value. In addition, the mutations now accept the entity type's own management privilege as an alternative to **Edit Entity** (for example **Manage Policies** for `dataHubPolicy`, **Manage Secrets** for `dataHubSecret`), matching the dedicated mutations for those types; Edit Entity on the target remains sufficient for every type.

- #19815 **(Sigma ingestion)** Sigma ended support for datasets as a data source on 2026-09-15, and a dataset-backed workbook element no longer returns SQL. The connector now recovers a Sigma Dataset's warehouse table from Sigma's connection metadata instead, so **Sigma Dataset** lineage URNs are built from `connection_to_platform_map` rather than `chart_sources_platform_mapping`. Three things to know:

  - **`env` and `platform_instance` move.** Without a `connection_to_platform_map` entry the URN uses the recipe's own `env` and no platform instance, where the SQL route used the mapping's.
  - **Adding an entry at all makes its `env` authoritative, and that field defaults to `PROD`.** So an entry added only to fix casing will move URNs to `PROD` unless you set `env` on it too.
  - **Identifier casing changes on platforms other than Snowflake.** The SQL route lower-cased every platform except BigQuery and DB2; this route lower-cases only Snowflake, so a Postgres table Sigma reports as `Analytics.Public.Orders` is emitted with that casing rather than `analytics.public.orders`. Setting `convert_urns_to_lowercase: true` explicitly restores the lower-cased spelling — but only for **Sigma Dataset table names**, and never for BigQuery or DB2, whose identifiers are case-sensitive. Data Model and workbook warehouse-table lineage are unchanged, and column identifiers on this route are not folded, so the same physical table can appear lower-cased via a Sigma Dataset and case-preserved via a Data Model in one run. Note a chart reading through a Sigma Dataset does pick up the flag on the table half of its `inputFields`, since that URN comes from this route.

  **Action:** add the Sigma `connectionId` to `connection_to_platform_map` with the `env` and `platform_instance` your warehouse connector used, plus `convert_urns_to_lowercase: true` if you want the old spelling for those table names. The connector warns when it detects a mapping whose `env` or `platform_instance` no longer applies.

- #18982 **(GMS / Groups)** `removeGroupMembers` now removes members of a group that never finished migrating to native membership. Such members hold only the legacy `groupMembership` aspect; previously the mutation stripped only `nativeGroupMembership`, reported success, and left the user in the group with their access intact. **Action:** none required. Automation that removed members from an unmigrated group and relied on them staying will now see them actually removed.

- **(GMS / Search V3 document IDs)** Search V3 Elasticsearch/OpenSearch documents now use a SHA-256 hex of the entity URN as `_id` instead of the URL-encoded URN. The full URN remains a document field (`urn`). V2 indices are unchanged. **Action:** none if Search V3 write was never enabled. If an environment already wrote V3 documents under URL-encoded `_id`s, hashed IDs are not an in-place rewrite — run RestoreIndices with `-a clean` (or reindex into a fresh index) so existing V3 docs are rewritten and the old URL-encoded documents are removed. A fill/reindex without clean leaves the previous `_id` in place, so updates create a duplicate. See [Search and Graph Reindexing](./restore-indices.md).

- #19673 **(pgQueue / empty-poll sleep)** Idle pgQueue consumers now back off exponentially (1s doubling to 5s) instead of a tight fixed sleep. `DATAHUB_PGQUEUE_EMPTY_POLL_SLEEP_MS` and `DATAHUB_PGQUEUE_MCL_EMPTY_POLL_SLEEP_MS` (YAML `postgres.pgQueue.consumerPoll.emptyPollSleepMillis` / `mclEmptyPollSleepMillis`) are removed and are **not** read as aliases. Use shared `DATAHUB_PGQUEUE_EMPTY_POLL_SLEEP_MIN_MS` (floor) plus per-topic ceilings `DATAHUB_PGQUEUE_MAE_USAGE_EMPTY_POLL_SLEEP_MS`, `DATAHUB_PGQUEUE_MAE_MCL_EMPTY_POLL_SLEEP_MS`, `DATAHUB_PGQUEUE_MCE_MCP_EMPTY_POLL_SLEEP_MS`, and `DATAHUB_PGQUEUE_PE_EMPTY_POLL_SLEEP_MS`. On the Python actions pgQueue event source, `poll_interval_seconds` is removed; set `empty_poll_sleep_min_millis` / `empty_poll_sleep_max_millis`. **Action:** delete the old env keys and recipe field. Set the new min/max knobs only if you need non-default idle sleep.

- #19673 **(pgQueue / maintenance cron)** `postgres.pgQueue.maintenance.intervalSeconds` must map to a constant pg_cron cadence: a minute interval that divides 60, an hour interval that divides 24, or exactly 86400 (1 day). Values such as 5 hours or 7 minutes fail SqlSetup (90 minutes and multi-day were already rejected). **Action:** use 1, 2, 3, 4, 5, 6, 10, 12, 15, 20, or 30 minutes; 1, 2, 3, 4, 6, 8, or 12 hours; or 1 day.

- #19549 **(Observability / Kafka queue time)** `KAFKA_CONSUMER_PERCENTILES` is removed, and DataHub no longer configures client-side percentile gauges for `messaging_queue_time_seconds`. Micrometer 1.13+ already ignored those percentiles when a histogram is enabled, so `quantile=` series were not exported. Histogram `_bucket` / `_count` series and SLO buckets are unchanged. **Action:** delete `KAFKA_CONSUMER_PERCENTILES` from your deploy config (it has no effect). If a dashboard or alert queries `messaging_queue_time_seconds{quantile="0.99"}` (or any other `quantile` label), switch it to `histogram_quantile()` over `messaging_queue_time_seconds_bucket`, or to an SLO bucket rate such as `1 - rate(..._bucket{le="64800"}[5m]) / rate(..._count[5m])`. See [Monitoring](../advanced/monitoring.md).

- #19554 **(CLI / Python)** Optional extras that pull `unstructured` / `unstructured-ingest` (`notion`, `confluence`, `unstructured`, `datahub-documents`) now pin patched releases that fix CVE-2026-71428. Those libraries require **Python 3.11+**, so installing those extras on Python 3.10 will fail at `pip install`. They are **no longer included in `acryl-datahub[all]`**, so `pip install 'acryl-datahub[all]'` will not install Notion, Confluence, unstructured, or documents ingestion. Core `acryl-datahub` and `[all]` remain **Python 3.10+**. Managed ingestion still installs the extra from the recipe source type. The full `acryldata/datahub-ingestion` image still ships those sources (it installs `[all,datahub-documents,notion,confluence]`); slim and locked images do not. **Action:** If you use Notion, Confluence, unstructured, or documents ingestion from a local CLI or venv, install the matching extra on Python 3.11 or later (for example `pip install 'acryl-datahub[datahub-documents]'` or `'acryl-datahub[all,notion,confluence,datahub-documents]'`). If you previously relied on `[all]` alone for those sources, add the extra explicitly. No extra install is needed on the full ingestion image.

- #19554 **(agent-context / Snowflake UDFs)** Generated Snowflake Python UDFs now set `RUNTIME_VERSION = '3.11'` instead of `'3.10'`. Re-applying the generated SQL runs `CREATE OR REPLACE FUNCTION` and replaces existing 3.10 UDFs. **Action:** Re-apply the generated UDF SQL after upgrading, and confirm the Snowflake account allows Python 3.11 UDFs.

- **(GMS / Timeseries read authorization)** Dataset profile, usage, and operations timeseries (and dashboard usage statistics) now require the matching **View Dataset Profile / Usage / Operations** privileges on Rest.li and OpenAPI as well as GraphQL. Dedicated timeseries APIs (`getTimeseriesAspectValues`, OpenAPI timeseries scroll, `getTimeseriesStats` with a URN filter) also require **Get Timeseries Aspect API** when REST API authorization is enabled. Single-aspect GET/HEAD of those aspects returns 403 when the viewer lacks the privilege; assembled entity GET omits the aspect. Aggregating a mapped sensitive aspect without a URN filter is denied. **Action:** grant the View Dataset Profile / Usage / Operations privileges (or rely on the default `view-dataset-sensitive` policy) to any API client that previously read these aspects with only entity GET. Chart usage statistics are unchanged.

- [#19445](https://github.com/datahub-project/datahub/pull/19445) **(GMS / Structured Properties)** Hard-deleting a structured property now requires soft-deleting it first. Hard deletion of an **active** structured property — or direct deletion of its `propertyDefinition` aspect — is rejected with an error, uniformly across the UI, GraphQL, OpenAPI, Rest.li, and the CLI. This closes a silent footgun: hard deletion leaves the property's qualified name behind in the entity search index mappings, so the name cannot be reused for a new property until the affected indices are reindexed. The UI delete flow now performs both steps automatically. Ingestion rollback (including `datahub ingest rollback --nuke`) and internal system operations are unaffected. **Action:** where automation previously issued a single hard delete, soft-delete first and then hard-delete: `datahub delete --urn "urn:li:structuredProperty:<id>" --soft`, then `datahub delete --urn "urn:li:structuredProperty:<id>" --hard` (or the equivalent two API calls: set `status.removed=true`, then delete the entity). Soft deletion is reversible, so it can also simply be left in place. To reuse a name burned by an earlier hard delete, remove the leftover mappings by running SystemUpdate with `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true` — see [Index Mappings Cleanup](../api/tutorials/structured-properties.md#index-mappings-cleanup).

- #19490 **(GMS / Structured Properties search indexing)** The `structuredProperties` object in entity search indexes is now mapped `dynamic: false`, and creating a structured property definition immediately adds an explicit field mapping to the search index of each entity type the property declares. Previously values were indexed via Elasticsearch dynamic mapping, which could lock a wrong `text` mapping and break search filters and facets on the property. New indexes refuse to dynamic-map structured property values; existing indexes keep their current mappings until reindexed. A value written for a property that declares no matching entity type — or written before its definition — is stored in `_source` but not searchable until the mapping exists and the document is next written. Re-saving a structured property definition re-applies (and repairs) its index mappings, since the mapping update is an idempotent put-mapping over the property's full declared entity-type set. **Action:** none for standard deployments. If you run with `ENABLE_STRUCTURED_PROPERTIES_HOOK=false`, structured property values on newly created indexes are no longer searchable at all (previously they were dynamic-mapped); re-enable the hook and re-save affected property definitions, or run SystemUpdate with `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` to rebuild the mappings (re-enabling the hook only maps definitions created or updated afterward).

- **(GMS / Role and group membership writes)** Writes to the aspects that grant a user privileges are now authorized at the aspect layer, uniformly across GraphQL, OpenAPI, and Rest.li, by `PrivilegeGrantAuthorizationValidator`. Adding a role to a user or group (`roleMembership`) requires **Manage Policies** — the privilege the Assign Role UI already demands. Adding a user to a group (`groupMembership` / `nativeGroupMembership`) requires **Edit Group Members**, and adding a corpGroup owner (`ownership`) requires **Edit Owners**; when the acting user is the one being added, both require **Manage Users & Groups** instead. Only additions are checked — removals and re-ingestion of unchanged membership always pass, and system/bootstrap writes are exempt. Previously entity-level authorization ignored the aspect name, so **Edit Entity** on a user (or on a group you own, via the Asset Owners policy) was enough to grant that user or group the Admin role. **Action:** grant **Manage Policies** to any automation that writes `roleMembership` outside the UI — ingestion recipes, scripts, or raw MCP emitters. Ingestion that only syncs group membership (LDAP, Okta, Azure AD, `datahub user upsert`) needs **Edit Group Members** or **Manage Users & Groups**, not Manage Policies. Group owners can no longer add themselves to groups they own, or grant those groups roles. Toggle via `metadataChangeProposal.validation.aspectAuthorization.privilegeGrant.enabled` (default `true`).

- **(GMS / Analytics API)** The raw analytics search endpoint `POST /openapi/v2/analytics/datahub_usage_events/_search` now requires the **Analytics API access** privilege (`GET_ANALYTICS_PRIVILEGE`) or **Manage System Operations**. Previously it accepted **View Analytics**, which every user holds through the default "All Users" policy, even though the endpoint forwards a caller-supplied search request directly to the search engine. **View Analytics** continues to grant the in-app analytics dashboard. **Analytics API access** is held by Admins by default. **Action:** grant **Analytics API access** to any service account or script that calls this endpoint.

- **(GMS / Compliance form assignment writes)** The `batchAssignForm`, `batchRemoveForm`, and `createDynamicFormAssignment` GraphQL mutations now require the **Manage Compliance Forms** platform privilege, the same privilege the create / update / delete form mutations already required. The same rule is enforced at the aspect layer by `FormAssignmentAuthorizationValidator`: changing which forms are associated with an asset (adding or removing entries in the `forms` aspect) or writing a form's `dynamicFormAssignment` aspect requires **Manage Compliance Forms**. Writes that only change prompt completion or verification state of an already-assigned form are unaffected, so assignees can still complete forms. System writes, including the dynamic assignment hook, are exempt. Previously these mutations performed no authorization check. Admins and Editors hold **Manage Compliance Forms** by default. **Action:** grant **Manage Compliance Forms** to any automation (for example `datahub forms upsert` or scripts writing the `forms` aspect) that assigns or unassigns forms outside the UI. Toggle via `metadataChangeProposal.validation.aspectAuthorization.formAssignment.enabled` (default `true`).

- #19745 **(GMS / Asset summary settings writes)** The `updateAssetSettings` GraphQL mutation and any write to the `assetSettings` aspect (OpenAPI, Rest.li, ingestion MCPs) now require **Edit Entity** or **Manage Asset Summary** on the target asset, enforced at the aspect layer by `AssetSettingsAuthorizationValidator`. Previously the GraphQL mutation performed no authorization check, so any authenticated user could change the asset-summary template of any asset. Admins, Editors, and asset owners hold **Manage Asset Summary** by default, and REST writes already required **Edit Entity**, so legitimately privileged callers are unaffected. Note that OpenAPI and Rest.li still authorize the write as a generic entity update, so **Manage Asset Summary** alone is not sufficient there; only the UI / GraphQL path honors the narrower privilege. System writes are exempt. **Action:** grant **Manage Asset Summary** (or **Edit Entity**) on the relevant assets to any automation that writes `assetSettings` outside the UI. Toggle via `metadataChangeProposal.validation.aspectAuthorization.assetSettings.enabled` (default `true`).

- #19295 **(GMS / Search indexing)** GMS refuses to start when it is consuming MCLs (`MAE_CONSUMER_ENABLED` or `MCL_CONSUMER_ENABLED`) and both UI indexing paths are off (`PRE_PROCESS_HOOKS_UI_ENABLED=false` and `PRE_PROCESS_HOOKS_REPROCESS_ENABLED` unset/false). Standalone MAE consumers apply the same check in `UpdateIndicesHook`. That combination stored UI-created entities without writing search documents (ingestion sources, execution requests, and other GraphQL creates never appeared in the UI). **Action:** leave `PRE_PROCESS_HOOKS_UI_ENABLED` at its default `true`, or set `PRE_PROCESS_HOOKS_REPROCESS_ENABLED=true` if you intentionally disabled the GMS fast path. Set the same pair on GMS and MAE (embedded GMS and standalone MAE). Helm charts that previously set both MAE env vars to false when GMS preprocess was on will fail MAE startup after this version — upgrade the chart with this GMS/MAE image. Kubernetes system-update scale-down cannot leave this invalid state: when it flips preprocess off it also sets `MAE_CONSUMER_ENABLED=false` in the same Deployment patch (and scales standalone MAE to zero). v1.7+ Helm defaults to ZDU, which skips scale-down entirely. See [#19119](https://github.com/datahub-project/datahub/issues/19119).

- **(GMS / Access Tokens)** Creating access tokens with **no expiry** (`NO_EXPIRY` / "Never") is **disabled by default**. Allowed finite durations are configured as a comma-separated ISO-8601 list (`ACCESS_TOKEN_ALLOWED_DURATIONS`, default `PT1H,P1D,P7D,P30D,P90D,P180D,P365D`). Exactly one of GraphQL `duration` (enum) or `durationIso` (ISO-8601 string) must be provided on create; use `duration: NO_EXPIRY` only when `ACCESS_TOKEN_ALLOW_NO_EXPIRY=true`. **Already-issued tokens (including never-expiring ones) keep working** — this is create-time policy only. Remote Executor token creation in Settings is shown to users with **Manage Metadata Ingestion**, independent of this never-expire policy. **Action:** To allow never-expire tokens again, set `ACCESS_TOKEN_ALLOW_NO_EXPIRY=true`. To customize available TTLs, set `ACCESS_TOKEN_ALLOWED_DURATIONS` (e.g. `PT1H,P1D,P30D,P1Y`). Month/year use fixed approximations (`P1M` = 30 days, `P1Y` = 365 days).

- **(Ingestion / Kafka Connect)** SQL Server (`mssql`) is now treated as a three-level platform (`database.schema.table`) in `has_three_level_hierarchy`. JDBC sink connectors default the schema to `dbo` when `schema.name` is unset, so sink URNs change from `database.table` to `database.dbo.table`. JDBC **source** connectors now take the three-level branch too: when the schema cannot be resolved from the connector config, the dataset is dropped (with a warning) instead of emitting a two-level URN. **Oracle JDBC sinks** now emit `schema.table` (`database_name` omitted); schema comes from `schema.name` / `db.schema` if set, otherwise `connection.user`. Previously a missing schema could produce a bare `table` URN. **Action:** none if your SQL Server assets were ingested with schema in the URN (the default). If a source connector starts warning `Could not find schema for table`, set `schema.name` (or equivalent) on the connector, or use `generic_connectors` to force the mapping. For Oracle, ingest without `add_database_name_to_urn`, or map the sink with `generic_connectors` using a `database.schema.table` `target_dataset`.

- **(Ingestion / Elasticsearch)** `acryl-datahub[elasticsearch]` now requires `opensearch-py` 3.x. The 3.x Python client still talks to OpenSearch 2 clusters; 2.x of the client is no longer installed. **Action:** none if you install via the extra. If you pin `opensearch-py` yourself, use `>=3.0.0,<4.0.0`.

- **(GMS / Search)** Query time canonicalization is now **on by default**. Time windows that DataHub derives from the wall clock — dataset usage stats, dataset operations stats, the dataset and dashboard usage summaries, search relevance ranking by usage, the analytics highlights and MCP tool-audit pages, the default lineage end time, and DataHub usage-event defaults — are rounded to a 1-hour bucket, so repeated requests for the same thing produce an identical Elasticsearch/OpenSearch query. The searches that only aggregate (the stats, summaries, usage ranking and analytics pages) can then reuse the shard request cache; the lineage and usage-event searches return documents, which that cache does not store, so they get no cache reuse. Rounding widens the window rather than narrowing it (lower bounds round down, upper bounds round up), so results are a superset of the exact window and no data is hidden; usage figures may include up to an extra hour at each edge of the window, which is most visible on short windows (the last-hour usage view can cover up to about four hours), and a `date_histogram` can gain a bucket at the boundary if documents fall in that sliver. The analytics highlights are the exception: they round both ends of their windows down, so the current and previous periods stay the same width for the percent change, and can leave out up to the last hour of data. Timestamps you supply explicitly (an API `startTime`, a lineage date range, a point-in-time bound) are never rounded. This is not a cache TTL — it only makes requests eligible to reuse a cache entry. **Action:** none for most deployments. To restore exact per-request timestamps set `SEARCH_QUERY_CANONICALIZATION_ENABLED=false`; to change the bucket set `SEARCH_QUERY_CANONICALIZATION_TIME_BUCKET_SIZE` and `SEARCH_QUERY_CANONICALIZATION_TIME_BUCKET_UNIT` (e.g. `5` and `MINUTES`; the bucket must be shorter than a day). The gauge `datahub.search.canonicalization.enabled` reports at startup whether the feature is running (1) or not (0), tagged `reason=enabled|disabled|invalid_config`; while it runs, the counters `datahub.search.canonicalization.applied` and `.changed` (bounds actually moved) report the work it does.

- **(Ingestion / SQL Profiling)** The legacy Great Expectations SQL profiler has been removed. The SQLAlchemy profiler — the default since v1.1.0 and at feature parity for dataset- and column-level metrics — is now the only SQL profiler. The `profiling.method` config option and the `acryl-datahub[profiling-ge]` install extra no longer exist. Recipes that still set `profiling.method` (`ge` or `sqlalchemy`) emit a deprecation warning and ignore the field, profiling with SQLAlchemy instead; for Unity Catalog, `profiling.method: ge` is now rejected (use `sqlalchemy` or `analyze`). **Action:** remove `profiling.method` from your recipes and drop the `profiling-ge` extra from your install command. This is unrelated to — and does not affect — the separate Great Expectations integration (`acryl-datahub[great-expectations]` / the `datahub-gx-plugin` package) that ingests GX validation results into DataHub.

- #18944 **(GMS / OpenAPI entity create authorization)** OpenAPI `createEntity` / `createGenericEntities` (and aligned create/patch batch paths) now authorize **each** URN in the request after building the MCP batch, using entity existence to choose Create vs Edit privileges. A principal with only **Create Entity** can no longer overwrite an existing entity via OpenAPI create/UPSERT. Type-level create checks alone are no longer sufficient for write authorization. OpenAPI `createAspect` authorizes via the batch-item change type: default aspect create-if-not-exists (`ChangeType.CREATE`) requires **Edit Entity**; inventing a missing entity (`createIfEntityNotExists=true` → `CREATE_ENTITY`) is existence-aware Create vs Edit. **Action:** Grant **Edit Entity** (or an equivalent edit privilege) to callers that update existing entities or use default `createAspect`; keep create-only policies for true creates. See [Policies](../authorization/policies.md#domain-separated-writers-vs-elevated-ingestion).

- #18944 **(GMS / Domain-scoped create & domain writes)** Ingest-time authorization now evaluates domain-scoped **Create Entity** / **Edit Entity** policies against **proposed** `domains` when establishing domains on a new entity or on an entity that has no `domains` aspect yet (`DomainWriteAuthorizationValidator`, plus proposed-domain seeding on RestLi/OpenAPI ingest). Domain-separated writers must include matching `domains` in the create (or first domains) write. Unscoped elevated ingestion policies are unchanged. Toggle via `metadataChangeProposal.validation.aspectAuthorization.domainWrite.enabled` (default `true`). **Action:** Domain-scoped write policies no longer need a separate unscoped create policy for the initial write when domains are proposed in-batch; update docs/runbooks that assumed domain filters could not authorize create.

- #18944 **(GMS / Domain-scoped Edit on `domains` PATCH)** `ChangeType.PATCH` always requires **Edit Entity** (never Create Entity). Domain-scoped Edit on a `domains` PATCH must allow **both** the before and after domain membership when domains already exist; when establishing first domains via PATCH, Edit is matched against the after domains only. Sync requests re-check inside the DB transaction after patch apply; async MCE consume skips user domain auth (authorized on the API thread before Kafka). **Action:** Grant Edit on both source and destination domains before moving assets between domains with a domains PATCH.

- #18699 **(Ingestion / MySQL, MariaDB, Doris, TiDB profiling)** `profiling.profile_table_row_limit` and `profiling.profile_table_size_limit` are now enforced on these sources. Previously both were accepted and ignored, so any value already set in your recipe will start filtering profiles on upgrade — re-check it before you upgrade. Both default to `null` on these sources rather than the shared 5M-row / 5GB defaults, so nothing changes unless you set them.

- #19099 **(Ingestion / sql-queries)** A run where nothing at all succeeds — every input line unparseable, or every query failing — now reports a failure and exits non-zero, instead of completing successfully with nothing to show for it. Individual bad rows are still skipped and counted as before, and a single malformed row no longer aborts the whole run. The `enable_lazy_schema_loading` option has been removed (it was never read), and two report fields were renamed: `num_queries_processed_sequential` is now `num_queries_processed`, and `num_temp_tables_detected` is now `num_temp_table_matches`. **Action:** remove `enable_lazy_schema_loading` from your recipe. If you re-ingest a partial query log and want to avoid replacing existing lineage, set `incremental_lineage: true`.

- #18548 **(Python SDK / Circuit breakers)** `datahub.api.graphql.BaseApi` and its `Assertion` / `Operation` subclasses now query GMS through `DataHubGraph` instead of a `gql` client, so they support OAuth, PAT, system auth and mTLS via `DatahubClientConfig`. The `transport=` constructor argument is replaced by `graph=` (a `DataHubGraph`), the `.client` attribute by `.graph`, GraphQL errors raise `GraphError` instead of gql's `TransportQueryError`, and passing both `datahub_token` and `datahub_auth` is rejected. Four behaviours come with the shared client, all of which the `gql` transport lacked: (1) an unset `timeout` now means a 30-second connect and read timeout instead of an unbounded wait; (2) failed requests are retried up to 4 times, POST included — `report_operation` is append-only and the server stamps its timestamp, so a request that fails after the write landed can add a duplicate operation row; (3) DataHub Cloud URLs go through `fixup_gms_url` (`:8080` dropped, `http` upgraded to `https`, `/gms` appended), where the `gql` transport posted to `<host>/api/graphql` verbatim; and (4) ambient credentials are honoured — `DATAHUB_AUTH_TYPE` env OAuth, and, when neither a token nor `datahub_auth` is supplied, the `DATAHUB_SYSTEM_CLIENT_ID` / `DATAHUB_SYSTEM_CLIENT_SECRET` pair, which turns a previously unauthenticated client into one acting as the system user. `BaseApi` logs the credential source it resolved at INFO. **Action:** code that constructed these classes with a custom `gql` transport must pass a `DataHubGraph` instead. Set `timeout` on the API or circuit-breaker config (`timeout_sec` in an Airflow connection extra, which the operators forward as `timeout`) if a poke must wait longer than 30 seconds on a slow GMS, and check that a client meant to stay unauthenticated does not run somewhere the system-client environment variables are set. Declarative auth on a circuit breaker is a config-level option: the Airflow operators build their config from the connection, which cannot express an `AuthConfig`, so OAuth for them comes from the `DATAHUB_AUTH_TYPE` environment variables with an empty connection password. The `acryl-datahub[circuit-breaker]` extra is now empty (it no longer pulls in `gql`); installing it still works, so no recipe or install change is required.

- **(Ingestion SDK / Connector support status)** Connector support tiers are now **Alpha**, **Beta**, and **GA**, replacing Certified, Incubating, and Testing. Tiers are assigned from production adoption and code ownership rather than by the connector author, so some connectors moved between tiers in this release; connector docs and the [integrations directory](https://docs.datahub.com/integrations) show the new badges. The old enum names were **removed**, not aliased: a custom source decorated with `@support_status(SupportStatus.CERTIFIED)` now fails at import with `AttributeError`. They were removed deliberately — kept as aliases, `CERTIFIED` would have silently published a brand-new connector as GA. **Action:** in any ingestion source you maintain outside this repository, replace `SupportStatus.CERTIFIED` with `SupportStatus.GA`, `SupportStatus.INCUBATING` with `SupportStatus.BETA`, and `SupportStatus.TESTING` with `SupportStatus.ALPHA`. Connector registries generated by older versions are still read correctly, so no regeneration is required.

- **(Logging / Log line format)** The default console/file pattern and the Loki aggregator appender's message pattern for `datahub-frontend`, `datahub-upgrade` (system-update), and GMS (`metadata-service`) no longer include the caller's source line number. Log lines now read `%logger{36} - %msg%n` instead of `%logger{36}:%L - %msg%n`. **Action:** update any log-parsing regex, dashboard, or alert rule that matches on a `logger:lineNumber` token in these services' logs to expect the logger name alone. Deployments with a custom `logback.xml` are unaffected; `mae-consumer` and `mce-consumer` did not include `%L` and are unchanged.

- [#19905](https://github.com/datahub-project/datahub/pull/19905) **(Ingestion / openapi)** The `get_token` recipe field is now a typed object (`request_type: get|post`, `url_complement`) instead of a free-form dict. An unrecognized key, a missing `request_type`/`url_complement`, or a `request_type: get` whose `url_complement` omits the `{username}`/`{password}` placeholders now fails recipe validation instead of failing later (or silently) at ingestion time. `get_token` is also now mutually exclusive with `token`/`bearer_token`. **Action:** none if your recipe already used `get_token: {request_type: ..., url_complement: ...}` with a single auth method (the common case). Fix any recipe that relied on a malformed `get_token` being silently ignored, or that set more than one of `token`/`bearer_token`/`get_token`.

- **(Actions / Kafka)** A DataHub Actions pipeline whose Kafka event source cannot reach the cluster (wrong `security.protocol`, bad SASL credentials, unreachable bootstrap servers) now fails instead of running silently. The source retries its first connection for 60 seconds, logging the underlying client error at ERROR, and then stops the pipeline. Once no pipeline in the `datahub-actions` process is running, the process now exits: with code 1 if any pipeline failed, so the container runtime restarts it, and with code 0 if every pipeline finished cleanly (for example a DataHub Cloud event source with `kill_after_idle_timeout: true`, which previously left the process running with nothing to do). Previously the process logged `Action Pipeline with name '...' is now running.`, consumed nothing, and stayed up, with librdkafka `FAIL` lines as the only symptom. A healthy source now also logs `Kafka event source for pipeline '...' connected to Kafka at ...`. **Action:** none for correctly configured deployments. If an actions pod starts crash-looping after upgrading, its Kafka connection settings were already wrong; the logs now say why. See [Kafka Event Source](../actions/sources/kafka-event-source.md#connection-failures).

### Known Issues

### Potential Downtime

- **(GMS / Structured Properties / search indices)** With `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true`, `ENABLE_STRUCTURED_PROPERTIES_COPY_TO_MISMATCH_REINDEX=true` (the default), and `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`, system-update `BuildIndices` reindexes entity search indices when an existing structured-property field's `copy_to` targets differ from the definition-driven mapping (for example adding `customFullTextSearchFields`). A put-mapping does not copy values already in the index into the new target, so those values stay out of full-text search until the reindex. All three flags are required. Mappings reindex defaults to off, so turning on system update alone does not start this reindex. **Action:** Expect longer system-update runtime on the first upgrade if any structured-property `copy_to` targets disagree with the index. Set `ENABLE_STRUCTURED_PROPERTIES_COPY_TO_MISMATCH_REINDEX=false` to skip that reindex and leave other structured-property system-update behavior intact.

### Deprecations

- **(OpenAPI)** OpenAPI v2 entity and relationship APIs (`/openapi/v2/entity`, `/openapi/v2/relationship`, including generated typed entity endpoints under `/openapi/v2/entity`) are deprecated in favor of `/openapi/v3/entity` and `/openapi/v3/relationship`. They remain available; plan removal in a future release after a deprecation notice period. Timeseries (`/openapi/v2/timeseries`), platform entity ingest (`/openapi/v2/platform/entities/v1`), and timeline (`/openapi/v2/timeline/v1`) under v2 are **not** deprecated by this change.

- **(Metadata Model / Semantic Model)** `semanticModelInfo.datasets` is deprecated. The field remains in the aspect for backwards-read of already-ingested data, but `@Relationship` / `@Searchable` annotations have been stripped so it no longer writes graph or search edges. Membership is member-side only: datasets use `semanticModelProperties.semanticModel` (`IsPartOf`), metrics use `metricInfo.semanticModel` (`ModeledBy`, non-lineage). Canonical metric lineage is `Metric → Semantic Model Dataset → Physical Dataset` via `metricUpstreams.datasetUpstreams` plus each logical dataset's `upstreamLineage`. **Action:** After upgrade, re-ingest your Semantic Models so `metricUpstreams` is populated with per-metric routing by the connector. **Metric-to-dataset lineage will be missing between the upgrade and the next ingest run.** Legacy Snowflake Semantic Views: run `datahub migrate snowflake-semantic-views` first. New writes must not populate `semanticModelInfo.datasets`. See [Semantic Model](../generated/metamodel/entities/semanticModel.md) and [Metric](../generated/metamodel/entities/metric.md).

### Other Notable Changes

- **(GMS / search)** Searches that send no filter at all (for example a keyword-only `searchAcrossEntities`, `search`, or `scrollAcrossEntities` call, or the OpenAPI entity search endpoints) now honor `SearchFlags.filterNonLatestVersions` (default `true`), so they no longer return superseded members of a version set. Previously the latest-version clause was only added when the request carried a filter, so the same query returned older versions without filters and hid them with any filter. Entities that are not versioned are unaffected. **Action:** none; set `filterNonLatestVersions: false` to keep returning every version.

- #19799 **(GMS / Lineage timeouts)** Impact-analysis lineage traversals (`searchAcrossLineage` / `scrollAcrossLineage`) that exceed `ELASTICSEARCH_SEARCH_GRAPH_TIMEOUT_SECONDS` now fail with a distinct timeout instead of a generic 500. GraphQL returns error extensions `code: 504` / `type: DEADLINE_EXCEEDED` (HTTP status stays 200 per GraphQL convention); Rest.li returns **HTTP 504**. In strict mode (`ELASTICSEARCH_SEARCH_GRAPH_IMPACT_PARTIAL_RESULTS=false`) a hop that runs out of time is now a timeout rather than truncated lineage returned as complete; in partial mode the response is marked `partial`. Timeouts are counted on the existing `datahub.lineage.graph_walk.errors` meter with `error_type="timeout"`. The lineage-visualization path (`getLineage`) is unchanged. **Action:** clients or alerts keyed on `SERVER_ERROR` / 500 for lineage failures should treat 504 / `DEADLINE_EXCEEDED` as a timeout and narrow the query (fewer hops, tighter filters) or raise the timeout.

- #19751 **(GMS / Column lineage APIs)** Querying **downstream lineage for a column** (`schemaField`) now also returns **metrics, charts, and dashboards** that consume that column, not only other columns. This applies to GraphQL `searchAcrossLineage` and other lineage APIs that walk via `LineageGraphFilters.forEntityType` (including `GraphService.getLineage`). The reverse is **not** true: lineage for a metric, chart, or dashboard still does **not** return columns. The UI lineage graph builds column-level edges on its own and is unchanged by this PR. `POST /openapi/v3/lineage/scroll` on a column also still omits metrics, charts, and dashboards — that endpoint uses lineage-annotated registry edges, not the schema-field walk used by `searchAcrossLineage`. **Action:** If an API client assumes every column-lineage result is a `schemaField`, update it to accept `metric`, `chart`, and `dashboard` (or filter those types out). No action if you only use the UI or OpenAPI lineage scroll.

- #18982 **(GMS / Groups)** Fixed two bugs in the inline migration of a group from legacy to native membership. The migration only read the first 500 members, so members past that were left on the legacy aspect while the group was marked native — which permanently disabled the retry. It also stamped the group native before granting native membership, so an interrupted run could leave members in no group at all and unable to re-migrate. Member reads and writes on the removal path are now batched as well. **Action:** none. A group left half-migrated by an earlier run is migrated on the next `addGroupMembers` or `removeGroupMembers` call only if its origin was never stamped; otherwise remove and re-add the affected members.

- **(GMS / AWS IRSA)** GMS owns a single process-wide `DefaultCredentialsProvider` constructed with `builder().build()` (not deprecated `create()`) and closed on shutdown. The AWS JDBC wrapper IAM plugin is bound to that provider (`AwsCredentialsManager.setCustomHandler`) so MySQL IAM token minting does not allocate a new default chain per reconnect. The wrapper is pinned to **4.4.0** (`wrapperPlugins=iam` only; MySQL/Postgres drivers unchanged). Iceberg warehouse credential vending reuses a shared or warehouse-scoped `StsClient` instead of building a new client per vend. AWS SDK Java v2 is pinned to **2.54.16**. On EKS IRSA, live `StsAssumeRoleWithWebIdentityCredentialsProvider` counts should stay near-flat (`jcmd <pid> GC.class_histogram`); growth of ~1.5k/hour was a credential-chain leak. **Action:** none; canary is histogram count, not RSS.

- **(Document embeddings)** The `datahub-documents` source no longer shifts embeddings onto the wrong chunk when a blank chunk sits between non-blank chunks (`characterOffset` still counts every chunk of the original text). Documents whose earlier `semanticContent` contained such a blank chunk stay misaligned until re-embedded, and the source skips documents whose source text hash is unchanged in incremental mode, so operators should force a re-embed for one run by setting `force_reprocess: true` (or disabling `incremental_mode`) in the recipe.

- **(Document embeddings)** The `datahub-documents` source no longer shifts embeddings onto the wrong chunk when a blank chunk sits between non-blank chunks (`characterOffset` still counts every chunk of the original text). Documents whose earlier `semanticContent` contained such a blank chunk stay misaligned until re-embedded, and the source skips documents whose source text hash is unchanged, so operators should force a re-embed for one run by setting `incremental.force_reprocess: true` (or `incremental.enabled: false`) in the `datahub-documents` recipe. Sources that embed documents inline as they ingest them (Notion, Confluence) re-embed a document when their own change detection sees it as new or changed.

- **(Document embeddings)** The `datahub-documents` source no longer shifts embeddings onto the wrong chunk when a blank chunk sits between non-blank chunks (`characterOffset` still counts every chunk of the original text). Documents whose earlier `semanticContent` contained such a blank chunk stay misaligned until re-embedded, and the source skips documents whose source text hash is unchanged, so operators should force a re-embed for one run by setting `incremental.force_reprocess: true` (or `incremental.enabled: false`) in the `datahub-documents` recipe. Sources that embed documents inline as they ingest them (Notion, Confluence) re-embed a document when their own change detection sees it as new or changed; to re-embed their already-ingested documents without waiting for a change, run `datahub-documents` once with `incremental.force_reprocess: true`, which also covers external documents (restrict it with `platform_filter: [notion, confluence]` if needed).

- **(Document embeddings)** The new `classical` embedding provider is a deterministic lexical hashing provider for CI, smoke tests and quickstarts, not semantic search. GMS refuses `EMBEDDING_PROVIDER_TYPE=classical` unless `CLASSICAL_EMBEDDING_ACKNOWLEDGE_LEXICAL_ONLY=true` is also set, and logs a warning while the provider is active. **Action:** none unless you opt in.

- **(Document embeddings)** The `datahub-documents` source no longer applies `embedding.rate_limit` / `documents_per_minute` to in-process embedding providers (`onnx`, and the new `classical`); they have no external API to protect, and a configured limit is now logged and ignored for them. **Action:** none.

- **(Document embeddings)** A server configured with the new `EMBEDDING_PROVIDER_TYPE=classical` needs an ingestion CLI from the same release or later. An older CLI pointed at such a server cannot map the provider, logs a warning, and ingests documents without embeddings. **Action:** upgrade the CLI (including any executor) before switching a server to `classical`.

- **(GMS / Java services)** Spring Framework **7.0.9**, Spring Boot **4.0.8**, and Spring Security **7.0.7** (current 7.0 / 4.0 patches). The temporary JDK 25 ClassFile-reader classpath shim is removed; the OOM fix shipped upstream in 7.0.9. **Action:** none for operators; rebuild/redeploy picks up the new JARs. Custom GMS plugins compiled against 7.0.8 remain binary-compatible.

- **(View authorization)** `VIEW_UNRESTRICTED_ENTITY_TYPES_ADD` and
  `VIEW_UNRESTRICTED_ENTITY_TYPES_REMOVE` now mutate the complete effective default list instead of
  replacing it. Operators can add or remove one entity type without restating every default
  unrestricted type. Stock application defaults live on `VIEW_UNRESTRICTED_ENTITY_TYPES` (merged
  with the registry baseline). An explicitly empty value keeps only the registry baseline.

- #19677 **(Documents / Semantic search)** Editing a document's text in the UI now also updates its semantic-search text. A document can carry a `semanticText` aspect, which holds a body that semantic search uses instead of the document's own text. Until now each caller had to update both, and the UI did not, so semantic search kept answering from the old text. A body edit through the UI or the GraphQL API now sets the semantic-search text to the new body. **Action for API clients:** a client that wants its own semantic-search text must pass `semanticText` on every call that changes the body; a call that changes the body without passing one replaces the stored value with the body. A title-only edit passes no body and changes nothing. Writes that go straight to the `documentInfo` aspect through the SDK, OpenAPI or Rest.li are not covered and still update the body on their own. Separately, a blank (whitespace-only) `semanticText` used to take priority and be embedded as whitespace, so the document could not be found even though its body was fine. A blank value now counts as missing everywhere the text to embed is chosen.

- **(GMS / AWS clients)** Shared object-storage `S3Client` and `StsClient` no longer fall through to the AWS SDK default credential chain when only a region is set. That path allocated a new IRSA `StsAssumeRoleWithWebIdentityCredentialsProvider` per builder. Clients are created from the shared `DefaultCredentialsProvider` bean, LocalStack dummy credentials (`AWS_ENDPOINT_URL`), or skipped. Iceberg catalog FileIO uses warehouse-vended static keys only. **Action:** none if GMS already has a shared AWS credentials bean or LocalStack; object storage / STS stay unavailable until credentials are explicit.

- **(GMS / GraphQL thread pool)** When `GRAPHQL_CONCURRENCY_SEPARATE_THREAD_POOL=true`, pool sizes no longer default to `availableProcessors() * 5 / * 100` (which followed node vCPU on Kubernetes). Defaults are 8-core equivalents: core `40`, max `800`, `SynchronousQueue` (`GRAPHQL_CONCURRENCY_QUEUE_SIZE=0`). GraphQL resolver fan-out is blocking I/O, so a small bounded queue plus `CallerRunsPolicy` on the Jetty thread can starve nested work; set `QUEUE_SIZE > 0` only if you want an `ArrayBlockingQueue`. Restore node-scaled sizing with `GRAPHQL_CONCURRENCY_SCALE_WITH_PROCESSORS=true`, or sentinels `CORE_POOL_SIZE < 0`, `MAX_POOL_SIZE <= 0`. The dedicated pool remains **off** by default.

- **(Ingestion / Dependencies)** `acryl-datahub` no longer caps `setuptools`, so it installs alongside `setuptools>=83` (which fixes CVE-2026-59890). `setuptools>=82` dropped `pkg_resources`, which the `redshift`/`cockroachdb` SQLAlchemy dialects still import at load, so ingestion installs a small `pkg_resources` compatibility shim at runtime before those load (temporary; removed once `sqlalchemy>=2` is adopted). `stopit`'s timeout helper is now vendored into `datahub.utilities` (MIT; behavior unchanged, still CPython-only), so the `powerbi` extra no longer depends on `stopit` and is fully decoupled from `setuptools`. **Action:** none. Installs under Airflow constraint files that pin an older `setuptools` are unaffected; the `>=83` floor is applied at lock time and in the `datahub-actions` image; the `datahub-ingestion` image resolves setuptools transitively (currently >=83, though not pinned for that image).

- **(GMS / GraphQL containers)** `Container.relationships(types: [IsPartOf], direction: INCOMING)` again returns all contained entities from the live graph (datasets, charts, dashboards, nested containers, etc.), matching pre–entity-graph-cache behavior. The nesting-only container graph cache remains for `parentContainers`, VBAC, and search filter expansion — not for this relationships listing. Prefer `Container.entities` when you need search-filtered asset listing under a container.

- #19440 **(Ingestion / Cube)** Cube views are ingested with subtype `Semantic Model` instead of `View` (dataset URNs unchanged). Optionally set `emit_semantic_model_entities: true` to emit first-class `semanticModel` / `metric` / `Semantic Model Dataset` entities instead of a view dataset — Cube datasets themselves stay `Cube`. That path changes view URNs (the view dataset is no longer emitted); re-ingest with stateful ingestion to drop the old view datasets. Charts that queried a view then point at the view's logical datasets. Requires a server that registers semanticModel/metric (DataHub Cloud >= 2.1.0, or OSS with `METRICS_ENABLED`). **Action:** re-ingest Cube. Saved searches for subtype `View` should use `Semantic Model`. To opt into first-class entities, set `emit_semantic_model_entities: true`.

- **(GMS / Search backend)** **OpenSearch 3.x is now a supported search backend** alongside OpenSearch 2.x and Elasticsearch 8.x. The engine version is auto-detected; no configuration change is needed to move a deployment from OpenSearch 2.x to 3.x. Internally, OpenSearch I/O no longer uses the deprecated `RestHighLevelClient` transport (retired by the OpenSearch project as of 3.0) — both 2.x and 3.x are served by a unified client layer with unchanged wire behavior. Two OpenSearch 3.x caveats: (1) 3.x rejects **new** indexes using the `nmslib` kNN engine — deployments configuring `semanticSearch.models.*.knnEngine: nmslib` must switch to `faiss` (the default) or `lucene`; GMS fails startup with a clear error otherwise. (2) 3.x enforces the 512-byte document-id limit on bulk writes; very long schema-field URNs that indexed on 2.x are rejected on 3.x (logged as bulk failures). For new 3.x deployments, set `ELASTICSEARCH_INDEX_DOC_IDS_SCHEMA_FIELD_HASH_ID_ENABLED=true`; GMS logs a startup warning when running against 3.x with hashing disabled. **Action:** none for existing 2.x deployments.

- **(GMS / Auth helpers)** `POST /auth/signUp`, `/auth/resetNativeUserCredentials`, `/auth/verifyNativeUserCredentials`, and `/auth/getSsoSettings` now require the GMS **system client** credentials, matching `/auth/generateSessionTokenForUser`. Frontend login, signup, password reset, and SSO continue to work (they already call these helpers with the system client). A user session token calling GMS `/auth/*` directly receives **401**. **Action:** none for standard deployments; if you called these GMS helpers with a user token, switch to the frontend routes or system client credentials.

- #19247 **(CLI)** `datahub check get-kafka-consumer-offsets` no longer crashes (`AttributeError: 'str' object has no attribute 'items'`) against servers that return the newer consumer-offset response formats. The command now queries `/openapi/operations/messaging/*/consumer/lag` first and falls back to the deprecated kafka endpoints on older servers. The table columns changed from `Topic`/`Consumer Group`/`Schema` to `Consumer Type`/`Consumer Group`/`Topic` (the old labels did not match the row content), and a new `-o/--output table|json` option emits normalized rows as JSON. **Action:** update any scripts that parse the table output, or switch them to `-o json`.

- **(GMS / Authorization)** New platform privilege `VIEW_SYSTEM_STATUS` grants read access to non-sensitive system status: messaging consumer lag, messaging transport, and registered consumers. It does **not** include system information (`/openapi/v1/system-info` and related endpoints), full system configuration, raw index access, throttle/rate-limit controls, or other operational mutations. `MANAGE_SYSTEM_OPERATIONS` remains a superset. The privilege is **not** on the default Admin or root boot policies; grant it explicitly (for example to a smoke/release-test PAT).

- **(GMS rate limiting)** Rate-limit policy is loaded once by `RateLimitEffectiveConfig`: Spring binds `application.yaml` toggles from the environment; bundled classpath `rate-limit-config.yaml` is the default file; `RATE_LIMITS_CONFIG_FILE` **replaces** that document (not merged with it); `RATE_LIMITS_CONFIG_JSON` Jackson-overlays the result. Hazelcast bootstrap and the rate-limit engine share that instance so file/JSON `endpoint.enabled` / `scoped.enabled` still provision map config. A missing mounted file or invalid JSON fails **GMS** startup; MAE/MCE/upgrade evaluate Hazelcast conditions without the engine and do not fail on a missing overlay. Documents may use `datahub.gms.rateLimits:`, a `rateLimits:` wrapper, or a bare fragment. `file:/etc/datahub/rate-limits.yaml` and a bare path both work. `RATE_LIMITS_CONFIG_FILE_ENABLED` remains ignored. **Action:** none if Helm already sets `RATE_LIMITS_CONFIG_FILE=file:/etc/datahub/rate-limits.yaml`. After upgrade, confirm `GET /openapi/v1/rate-limits/config` shows the mounted `endpoint.rules` and GMS logs `Registered endpoint rate limit rule`.

- **(Security / Dependencies)** Logback (`logback-classic` / `logback-core`) bumped from 1.5.32 to **1.5.38** for CVE-2026-9828 (`HardenedObjectInputStream` overly broad `java.lang`/`java.util` deserialization allowlist; fixed in 1.5.33+) and CVE-2026-10532 (Proxy class deserialization; fixed in 1.5.38). **Action:** none for operators; rebuild/redeploy picks up the new JARs. DataHub does not expose Logback `SimpleSocketServer` / `SimpleSSLSocketServer` by default.

- **(Security / Dependencies)** Apache Log4j API/Core bumped from 2.25.4 to **2.25.5** for CVE-2026-49844 (`MapMessage.asJson()` emitting non-RFC-8259 tokens for NaN/Infinity). **Action:** none for operators; rebuild/redeploy picks up the new JARs.

- **(Security / Dependencies)** Apache Parquet stack (`parquet-avro`, `parquet-hadoop`, `parquet-jackson`) bumped from 1.17.1 to **1.18.0**. `parquet-jackson` shades Jackson under `shaded/parquet/`; 1.18.0 refreshes that shade to jackson-databind **2.22.1**, covering CVE-2026-54512/54513 and related jackson-databind issues that required 2.21.4+. Application-classpath Jackson remains separately pinned. **Action:** none for operators; rebuild/redeploy picks up the new JARs.

- **(Security / Dependencies)** Apache Parquet stack bumped from 1.18.0 to **1.18.1** for CVE-2026-73334 (`org.apache.parquet.crypto.keytools`: file-controlled KMS URL forwarded to a pluggable `KmsClient` without host validation). 1.18.1 disables file-controlled KMS URLs by default. **Action:** none for operators; rebuild/redeploy picks up the new JARs. DataHub does not use Parquet envelope encryption / keytools.

- **(Security / Dependencies)** Apache Thrift `libthrift` bumped from 0.23.0 to **0.24.0** for CVE-2026-48586 (`TZlibTransport` decompression does not consistently count inflated bytes against the max message size, allowing a zip-bomb DoS). The artifact is forced transitively via Jena ARQ. **Action:** none for operators; rebuild/redeploy picks up the new JARs.

- **(Security / Dependencies / Frontend SSO)** pac4j (`pac4j-core` / `pac4j-oidc`) bumped from 6.4.2 to **6.5.8** and `play-pac4j` from 13.0.2 to **13.0.3** for CVE-2026-82461 (Keycloak access-token roles trusted without signature/issuer/audience/expiry validation), CVE-2026-82462 (OIDC callback accepted an access token with no authorization code or ID token, allowing session forgery via token substitution), CVE-2026-82463 (reversed `CheckProfileTypeAuthorizer` check), CVE-2026-82464 (backslash-prefixed logout open redirect) and CVE-2026-82465 (unsigned SAML `LogoutRequest` could destroy a session); 6.5.8 also rejects logout redirect URLs containing control characters or spaces. Transitively bumps `nimbus-jose-jwt` to 10.9.1, `oauth2-oidc-sdk` to 11.38.2 and `json-smart` to 2.6.0. **Action:** none for operators; rebuild/redeploy picks up the new JARs. The OIDC callback now requires an authorization code or ID token, which is already the case for the standard authorization-code flow DataHub uses.

- **(Ingestion / Snowflake)** Semantic views now keep their logical tables' stored casing. Logical table names were previously uppercased before use, which mangled the name shown on each logical dataset (a table declared `Orders` appeared as `ORDERS`) and silently merged logical tables that differ only by case — legal in Snowflake over two different base tables — so one table's dataset, columns and metrics were dropped, and in the non-semantic-model path its columns were given column-level lineage pointing at the wrong physical table. Primary-key and join-key column names follow the same rule and now honour `preserve_column_case`. **Action:** none for most deployments — with the default `convert_urns_to_lowercase: true` the dataset URNs are unchanged, because the name was lowercased after being uppercased and still is. If you run `semantic_views.enabled: true` **and** `convert_urns_to_lowercase: false` **and** a logical table whose name is not already uppercase, that table's dataset URN changes (for example `….ORDERS` becomes `….Orders`) and the previously ingested entity is orphaned; soft-delete the old one or re-ingest with stateful ingestion so it is cleaned up.

- **(Ingestion / Snowflake)** New `preserve_column_case` option keeps Snowflake's column casing in field paths and column-level lineage. Snowflake's quoted identifiers let columns that differ only by case (for example `"col"` and `"COL"`) coexist in one table; until now both were lowercased to the same field path, and the duplicate was then dropped before the schema was written, so one of the columns disappeared from DataHub entirely along with its lineage, tags and profile. The connector now warns whenever columns collapse onto one field path, so affected tables can be found without changing any configuration. **Action:** none by default — `preserve_column_case` is `false`, and output is unchanged. If the new warning appears, set `preserve_column_case: true` to keep the columns distinct. It is also worth enabling without any collision if you use quoted mixed-case columns at all: a column stored as `"MixedCol"` can only be queried by that spelling, so the lowercased field path does not name anything you can select. Note that the option applies to every column, not only quoted or mixed-case ones — with it on, an unquoted column stored as `CUSTOMER_ID` keeps that casing in its field path instead of being lowercased to `customer_id`. Treat this as a one-way door: the option is part of every column's `schemaField` URN, so enabling it after data has been ingested re-keys every column and orphans column-level tags, glossary terms and documentation attached in the UI. Set it once, before the first run, and set it the same way on any `snowflake-queries` recipe pointed at the same account, or their field paths will not line up. Check other sources that resolve Snowflake columns before enabling it. Tableau resolves Snowflake upstream column names against the ingested Snowflake schema, on both its datasource and virtual-connection lineage paths, so it follows whichever casing this option produces and needs no setting of its own. That does make ingestion order matter: ingest Snowflake before Tableau, because Tableau matches against the Snowflake schema already in DataHub, and if Tableau runs first it falls back to lowercasing and its column-level lineage stays missing until the next Tableau run. Looker, Mode and Hex already adopt the ingested casing and need no change.

- **(Ingestion / SQL Profiling)** The SQLAlchemy profiler no longer loses columns that differ only by case. Dialects that normalize identifiers (Snowflake, Oracle) fold reflected column names, so a table with quoted identifiers such as `"col"` and `"COL"` had one of them silently dropped during reflection and left unprofiled. The profiler now re-reads the column list and addresses each column by its as-stored, quoted name. Tables without such a collision, and dialects that do not normalize identifiers, are unaffected. Recovering the column does not always mean you will see two sets of statistics: the profile has to attach to a field the source declared, so on Oracle — whose source folds column names when it builds the schema — a case-only pair stays a single field and only one column's statistics can attach. The profiler now warns in that case, naming the table and the folded path, instead of dropping the second profile silently. Relatedly, Snowflake profile field paths now line up with schema field paths: a column whose stored name was mixed-case and quoted (for example `"MixedCol"`) previously produced a profile that never attached to its schema field, because the driver preserved the casing while the schema lowercased it. **Action:** none. Profiles that were silently unattached now attach, so previously blank column statistics start appearing after the next profiling run. If the new warning about dropped column statistics appears, the two columns share one field path and only one column's statistics are kept — which one depends on column order, so treat the surviving values as belonging to either column. The warning names the table and the folded path so the affected tables can be found.

- #19005 **(Spark lineage / acryl-spark-lineage)** Fixed three defects that silently dropped lineage from the shaded Spark agent, all introduced when the agent began relocating its bundled dependencies. (1) Kafka structured-streaming reads produced **no input datasets** at all, because relocating `org.apache.kafka` rewrote the class-name constant OpenLineage compares against and Spark supplies the canonical `TopicPartition`. (2) Redshift relation lineage was never emitted, because `spark-redshift-community` is provided at runtime but was being relocated. (3) All of the agent's vendored OpenLineage customizations were **inert in the shipped jar**: our copy and the upstream copy were both packaged at the same path and the JVM resolved the upstream one. Separately, the JNI-backed compression libraries (snappy-java, zstd-jni, lz4-java) and JNA are no longer bundled — relocating them broke native symbol resolution, so enabling `compression.type` on the Kafka emitter failed with `UnsatisfiedLinkError`; Spark supplies all of them. **Action:** none required, and Kafka/Redshift lineage starts appearing after upgrade. Note that fix (3) means the agent's dataset path handling (PathSpec / `file_partition_regexp` / trimmer configuration) now genuinely takes effect in the shaded jar, so dataset names for file-based sources may change to the intended, trimmed form — review `spark.datahub.platform.<platform>.path_spec_list` if you tuned it against the previous behavior.

- #19103 **(Ingestion / Document sources)** The `min_text_length` filter now defaults to `0` (was `50`) for the `datahub_documents`, `notion`, and `confluence` sources, so short (non-empty) documents are embedded for semantic search by default instead of being silently skipped. Empty documents are still skipped (`skip_empty_text` / `skip_empty_documents`) — except Confluence hierarchy parent pages, which stay exempt from the empty/short filters so they can anchor the tree. **Action:** none to start embedding short documents; set `min_text_length` (`filtering.min_text_length` for Notion/Confluence) above `0` to restore length-based filtering. Re-running ingestion after upgrade embeds previously-skipped short documents, which increases embedding calls and index size accordingly. Relatedly, `datahub_documents` now falls back to a single text element when the markdown partitioner produces none (e.g. a one-character document), so any non-empty document stays embeddable instead of being silently dropped.

- **(Ingestion / Elasticsearch)** The `elasticsearch` source now uses `opensearch-py`, supporting both Elasticsearch and OpenSearch. The `api_key` config option is now typed as a list `[id, api_key]` or a base64-encoded string (its documented forms) instead of accepting any type. **Action:** none if `api_key` is already given as a list or string.

- #18690 **(Ingestion / SQL Profiling)** New `profiling.profiling_isolation_level` option for the SQLAlchemy profiler. By default the profiling connection is unchanged: one transaction spans the whole table profile, exactly as before. On MySQL this pins an InnoDB read view and grows the undo log for the duration of each table's profile; on Postgres it holds the connection idle-in-transaction and blocks `VACUUM`. If you see either symptom, set `profiling_isolation_level: AUTOCOMMIT` so each profiling `SELECT` runs on its own. Note the trade-off: under `AUTOCOMMIT` (or `READ_COMMITTED`) individual metrics come from different snapshots, so a profile of a concurrently-written table can be internally inconsistent (for example `uniqueCount` can exceed `rowCount`; this is not clamped). On Postgres this costs nothing, since `READ COMMITTED` already took a fresh snapshot per statement. On MySQL InnoDB it gives up the single consistent snapshot that `REPEATABLE READ` provided — set `profiling_isolation_level: REPEATABLE_READ` if you need both a consistent snapshot and an explicit level.

- **(Operations / Elasticsearch ZDU)** Incremental (zero-downtime) reindex Phase 1 now validates the alias swap against the **launch-time source document count**, not a live alias count. Live writes during the copy are expected and are covered by Phase 2 catch-up after the swap. A failed swap marks the index `FAILED` and deletes the next index so the following system-update run reindexes from scratch instead of retrying a doomed swap. Reindex polling also waits for the ES `_reindex` task to finish (when status is available) before treating matching doc counts as complete, so a mid-copy sample cannot falsely finish Phase 1.

- **(Operations / Elasticsearch ZDU)** Stall detection no longer stacks a second `_reindex` into the same destination while the current ES task is still running or its status cannot be read (`ELASTICSEARCH_BUILD_INDICES_WAIT_FOR_UNRESOLVED_REINDEX_TASK`, default `true`). Previously a destination already at 100% looked like "no progress," exhausted `numRetries`, marked the index `FAILED`, and deleted the copy so the next system-update pod recopied from scratch. **Action:** none; set the env var to `false` to restore overlapping stall-retries.

- **(Metadata Model / Data Products)** `dataProductProperties` now includes an optional `parentDataProduct` URN so Data Products can nest in a parent-child taxonomy (mirroring Domains' `parentDomain`). The field is additive; existing Data Products are unchanged (null parent). No migration or reindex is required. Free-text search may match child products on the parent URN string, the same way `parentDomain` already behaves.

- #16319 **(Auth / Query entities)** Adds two distinct query-visibility privileges. `VIEW_ENTITY_QUERIES` (Dataset, Chart, Data Job) gates queries, view definitions, and `topSqlQueries` in dataset usage statistics (numeric usage data stays gated by `View Dataset Usage` alone); a user needs it on at least one subject dataset to read a query (`QUERY_ENTITY_AUTHORIZATION_REQUIRE_ALL_SUBJECTS=true` requires all of them; `QUERY_ENTITY_AUTHORIZATION_ENABLED=false` disables read enforcement). `VIEW_ALL_QUERIES` is platform-level and unconditional — it short-circuits the per-dataset check entirely, is never consulted by write checks, and is the only way to read a query with no recorded subject datasets, or to satisfy `REQUIRE_ALL_SUBJECTS` for `topSqlQueries` (whose bare SQL strings carry no per-statement dataset list to check). On upgrade, one-time system-update steps backfill both onto every policy that already grants `View Entity Page` (`VIEW_ENTITY_QUERIES` also backfills onto `View Dataset Usage`-only policies, so a usage-only policy doesn't silently lose its pre-upgrade `topSqlQueries` access); fresh installs get both via the default policies regardless of `VIEW_AUTHORIZATION_ENABLED`. **Action:** neither backfill is surgical, and nothing prunes `VIEW_ALL_QUERIES` automatically — if you want the new per-dataset restriction to actually take effect, revoke `VIEW_ALL_QUERIES` from the relevant policies yourself. Under `VIEW_AUTHORIZATION_ENABLED=true`, the upgrade backfill narrows `VIEW_ALL_QUERIES` to built-in (`editable=false`) policies only, but this requires `VIEW_AUTHORIZATION_ENABLED` to reach the **system-update job's own environment** (the stock compose file already passes it through); a custom Helm chart or compose stack must do the same, or the backfill silently treats view authorization as off and widens every matching policy instead — `BOOTSTRAP_SYSTEM_UPDATE_VIEW_ALL_QUERIES_PRIVILEGE_ENABLED=false` skips the backfill entirely (including the intended Root/built-in-role grant) rather than narrowing it, so pass the environment variable through to the system-update job first. Separately, `QUERY_ENTITY_AUTHORIZATION_REQUIRE_ALL_SUBJECTS` now defaults to `COMPAT` (was `false`): a no-op unless `VIEW_AUTHORIZATION_ENABLED` is on, in which case every Query-entity read (direct reads, `listQueries`, REST/OpenAPI, search/related-entity masking) requires `VIEW_ENTITY_QUERIES` on **all** of a query's subject datasets — the same require-all rule view authorization already applied to Query entities via `View Entity Page`, so default users see no change. It matters once you deliberately restrict: if you enable view authorization and revoke `VIEW_ALL_QUERIES` from a policy, users on that policy who hold `VIEW_ENTITY_QUERIES` on only some of a multi-dataset query's subjects stop seeing that query everywhere, including the dataset's Queries tab. `topSqlQueries` is the exception and stays any-subject. Set the var to `false` explicitly to keep any-subject reads under view authorization. Also note that a policy created **after** upgrading that grants only `View Entity Page` no longer reveals query SQL; grant `View Entity Queries` explicitly (the backfill covers policies that existed at upgrade time). See [Policies](../authorization/policies.md#query-entities).

- #18987 **(GMS / GraphQL)** GraphQL entity hydration now fetches only the aspects a query's selection set requires (schema-driven aspect mapping), instead of each entity loader's full default aspect set. Reduces primary-store reads on search cards, entity profiles, and browse. **Action:** none; set `GRAPHQL_ASPECT_OPTIMIZATION_ENABLED=false` to revert to legacy full-aspect hydration if a specific query or page regresses.

- #18924 **(Ingestion / SDK)** DataJobs emitted through the Python SDK now set the parent DataFlow's browse-path entry `id` to the DataFlow URN instead of the raw flow id. This lets Browse (V2) resolve and show the flow's display name rather than an opaque id — most visibly, Airbyte connections that previously appeared as UUID folders now show their connection name. This affects every connector that emits DataJobs via the SDK (for example Airbyte, Fivetran, Azure Data Factory, Flink, Informatica, dlt). The change is to emitted metadata only; there is no model change and no reindex is required. **Action:** none is strictly required, but re-ingest the affected pipelines to refresh their browse paths and pick up the improved navigation.

- **(GMS / Semantic search)** The GraphQL `semanticSearch` and `semanticSearchAcrossEntities` resolvers no longer escape `/` in the query text. The semantic query only feeds the embedding provider for kNN (it never reaches an Elasticsearch `query_string` clause), so the escape changed the embedded text for queries containing paths or URLs and could lower recall. The same resolvers now reject a blank query with a `BAD_REQUEST` error instead of embedding empty text. Keyword search resolvers are unchanged. **Action:** none.

- #19547 **(Ingestion / dbt)** When `target_platform_instance` is set, dbt's target-platform sibling entities (stub entities dbt creates for warehouse tables the warehouse connector hasn't itself ingested, e.g. a `source` node excluded by the connector's `deny` pattern) now get a `browsePathsV2` built from the entity's real container hierarchy instead of a plain-text guess. This corrects any previously-written path in that guessed shape — including the one #18539 introduced — on the next dbt ingestion run; entities the warehouse connector has ingested are unaffected, since their container-based path is never touched. Separately, `emit_target_platform_display_name` (patches `datasetProperties.name` on those same container-less stub entities, which otherwise show the full dotted `instance.database.schema.table` string in place of a table name) now defaults to `true`. **Action:** none required — both changes self-correct on the next dbt run for recipes with `target_platform_instance` set; recipes without it are unaffected. Set `emit_target_platform_display_name: false` to opt back out of the display-name patch.

### Environment Variables

- `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_ENABLED` (default `true`) — Run the one-time sweep that writes asset-side `dataProducts` from stored `dataProductProperties`. See Other Notable Changes above and [Environment Variables](../deploy/environment-vars.md).

- `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_DELAY_MS` (default `1000`) — Delay between scan batches and patch ingest chunks during that sweep.

- `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_LIMIT` (default `0`) — Max Data Products to scan (`0` = no limit).

- `GRAPHQL_ASPECT_OPTIMIZATION_ENABLED` (default `true`) — Schema-driven GraphQL aspect fetching. See Other Notable Changes above and [Environment Variables](../deploy/environment-vars.md).

- `ELASTICSEARCH_BUILD_INDICES_WAIT_FOR_UNRESOLVED_REINDEX_TASK` (default `true`) — Skip stacking another `_reindex` while the current ES task is unresolved. See Other Notable Changes above and [Environment Variables](../deploy/environment-vars.md).

## v1.7.0.1

Patch release for v1.7.0 — security and authorization hardening, CVE dependency bumps, graph-cache and lineage fixes, optional optimistic locking, and the remainder of the custom-assertion stack. Full changelog: [v1.7.0...v1.7.0.1](https://github.com/datahub-project/datahub/compare/v1.7.0...v1.7.0.1).

Requirements:

- CLI / Python SDK: 1.7.0.9
- Helm Chart: 1.1.0

### Breaking Changes

- #18886 **(GMS / Auth)** The hardcoded `systemClientSecret` default (`JohnSnowKnowsNothing`) has been removed from the server configs. **Action:** set `DATAHUB_SYSTEM_CLIENT_SECRET` on GMS, MAE/MCE/PE consumers, the frontend, and Actions before upgrading — services relying on the built-in default will fail to authenticate.

- #19508 **(GMS / Timeseries read authorization)** Dataset profile, usage, and operations timeseries (and dashboard usage statistics) now require the matching **View Dataset Profile / Usage / Operations** privileges on Rest.li and OpenAPI as well as GraphQL. Dedicated timeseries APIs (`getTimeseriesAspectValues`, OpenAPI timeseries scroll, `getTimeseriesStats` with a URN filter) also require **Get Timeseries Aspect API** when REST API authorization is enabled. **Action:** grant those privileges (or rely on the default `view-dataset-sensitive` policy) to API clients that previously read these aspects with only entity GET. Chart usage statistics are unchanged.

- #19360 **(GMS / Role and group membership writes)** Writes to aspects that grant privileges are now authorized at the aspect layer across GraphQL, OpenAPI, and Rest.li. Adding a role (`roleMembership`) requires **Manage Policies**; adding a user to a group (`groupMembership` / `nativeGroupMembership`) requires **Edit Group Members**; adding a corpGroup owner (`ownership`) requires **Edit Owners** — or **Manage Users & Groups** when the actor is adding themselves. Only additions are checked; removals, unchanged re-ingestion, and system writes pass. Previously **Edit Entity** on a user was enough to grant that user the Admin role. **Action:** grant **Manage Policies** to automation that writes `roleMembership` outside the UI; membership-only sync (LDAP, Okta, Azure AD, `datahub user upsert`) needs **Edit Group Members** or **Manage Users & Groups**. Toggle via `metadataChangeProposal.validation.aspectAuthorization.privilegeGrant.enabled` (default `true`).

- #19212 **(GMS / View Authorization)** When `VIEW_AUTHORIZATION_ENABLED=true`, `container` and `schemaField` are view-restricted by default (they are no longer on the stock unrestricted overlay; `container` is no longer `viewUnrestricted` in the registry). **View Entity Page** on a schema field inherits from the parent dataset encoded in the schemaField URN, then falls back to a direct grant on the column. GraphQL container loads use field-strip redaction when the actor lacks View Entity Page. **Action:** ensure View Entity Page policies cover containers (and parent datasets for columns) you still want users to open. Do not re-add `document` / `schemaField` / `container` via `VIEW_UNRESTRICTED_ENTITY_TYPES_ADD` unless you intentionally want them to bypass view checks. OSS gates entity pages / post-search masking only — it does not get Cloud query-time search pushdown.

### Known Issues

### Potential Downtime

### Deprecations

- #18882 **(Assertions / Metadata Model + Ingestion)** `AssertionType.DATASET` and `DatasetAssertionInfo` are deprecated for new writes. External / self-reported assertions must use `AssertionType.CUSTOM` with expanded `CustomAssertionInfo`. On the next run after upgrade, dbt, Great Expectations, and YAML data-contract writers emit `CUSTOM` instead of `DATASET` for the same checks. **Assertion URNs are unchanged** and run history is preserved. Assertions that are never re-ingested stay as stored `DATASET` aspects until overwritten. See [Custom Assertions](../api/tutorials/custom-assertions.md).

### Other Notable Changes

**Custom assertions:**

- #18882 **(Assertions)** Completes the custom-assertion stack on the v1.7.0 line (API/SDK, UI, `assertionNote` aspect, and dbt/GX/data-contract writers). User-authored assertion notes are stored in a dedicated `assertionNote` aspect so ingestion can fully upsert `assertionInfo` without overwriting notes. A resumable system-update step copies existing embedded notes to the new aspect. Operators can tune the migration with `SYSTEM_UPDATE_ASSERTION_NOTE_MIGRATION_ENABLED`, `_BATCH_SIZE`, `_DELAY_MS`, and `_LIMIT`.

**Security fixes:**

- #19297 **(Auth)** The built-in self policy granted to every actor on their own entity was flattening the full ENTITY READ privilege map, which also handed out edit privileges on your own corpuser entity. It is now limited to `VIEW_ENTITY_PAGE` and `GET_ENTITY`.
- #19316 **(Auth)** `POST /auth/signUp`, `/auth/resetNativeUserCredentials`, `/auth/verifyNativeUserCredentials`, and `/auth/getSsoSettings` now require GMS **system client** credentials, matching `/auth/generateSessionTokenForUser`. A user session token calling these GMS helpers directly gets **401**; frontend login, signup, password reset, and SSO are unaffected.
- #19384 **(Auth)** Aspect authorization no longer trusts client-supplied `appSource` system metadata to identify system writes.
- #19405 **(Auth)** Incidents raised on a schema field are now authorized against the parent entity.
- #19463 **(OpenAPI)** Unauthorized lineage scroll endpoints are redacted as restricted rather than leaking relationship data.
- #19298, #19299, #19300 **(UI)** Stored XSS fixes: query and incident descriptions are sanitized (the legacy `MarkdownViewer` is removed), the documentation editor's PDF preview iframe `src` is sanitized, and dangerous `renderUrl` schemes on embeds are rejected.
- #19515, #19526, #19561 **(Ingestion)** CLI report secret masking is unified, idempotent, and fail-closed (mask before truncation; install once per process so concurrent runs cannot unmask). #19332 scrubs secrets from recorded HTTP cassettes.
- #19483 **(GMS / AWS)** Share a process-wide AWS credential provider and S3/STS client lifecycle so OpenSearch IAM signing, Bedrock embeddings, STS, and object storage do not leak IRSA refresh tasks.

**GMS, graph cache, and lineage:**

- #19489 **(GraphQL)** `Container.relationships(types: [IsPartOf], direction: INCOMING)` again returns all contained entities from the live graph.
- #19498, #19288, #19301, #19412 **(GMS)** Entity-graph cache no longer silently drops relationships; indexed search fields are fetched for the cache; null relationship endpoints are skipped; hierarchy graph fallback batches frontier scrolls.
- #19268 **(Graph)** `relatedEntityTypes` matching is case-insensitive.
- #19413 **(Lineage)** `scrollAcrossLineage` traversal is bounded to prevent GMS OOM.
- #19404, #19476, #18266 **(Perf)** Cache corpGroup `roleMembership` via `SystemEntityClient`; use a cached aspect for per-request CorpUserFlags; batch-load Dashboard `usageStats` buckets and metrics.
- #19249 **(GMS / writes)** Optional optimistic locking (`OPTIMISTIC_LOCKING_ENABLED`, default `false`) replaces `SELECT FOR UPDATE` with compare-and-set on `SystemMetadata.version` for Ebean storage. Optional `SCOPED_RETRY_ENABLED` and `ENTITY_WRITE_LOCK_BACKEND=hazelcast` mitigate write thundering-herd; PostgreSQL aspect writes also acquire row locks in consistent primary-key order. All of these default off. See [Environment Variables](../deploy/environment-vars.md).

**Ingestion:**

- #18889 **(Ingestion)** Exclude nltk 3.10.1, which silently breaks document chunking.
- #19506 **(Ingestion)** Raise the GitPython floor to 3.1.58 for upstream security fixes.
- #19605 **(CLI)** Bundled default CLI / Python SDK is **1.7.0.9**.

**Dependency CVE bumps:**

- Logback 1.5.38 (CVE-2026-9828, CVE-2026-10532), Log4j 2.25.5 (CVE-2026-49844), Netty 4.2.17.Final (CVE-2026-59902), libthrift 0.23.0 (CVE-2026-43869), Jetty 12.1.10 (CVE-2026-10050), httpcore5 5.4.3 (CVE-2026-54399), micrometer-core 1.16.6 (CVE-2026-40983, CVE-2026-40984), reactor-netty-core 1.3.6, netty-reactive-streams 3.0.9, wire-runtime 6.3.0 (CVE-2026-45799).
- Apache Parquet 1.18.0, which refreshes its shaded Jackson to jackson-databind 2.22.1 (CVE-2026-54512, CVE-2026-54513).
- httpclient5 5.6.3 (CVE-2026-64607), Spring Boot / Spring Kafka 4.0.7 (CVE-2026-41001), OpenTelemetry Java agent 2.28.0 (CVE-2026-54704), mariadb-java-client 2.7.14 (CVE-2026-55856 / 55857 / 55858).
- Python ingestion: nltk 3.10.3 (CVE-2026-12075); datahub-actions image cache-bust for setuptools CVE-2025-47273.

### Environment Variables

- `OPTIMISTIC_LOCKING_ENABLED` (default `false`) — Use CAS aspect writes instead of `SELECT FOR UPDATE` with Ebean storage.
- `SCOPED_RETRY_ENABLED` (default `false`) — Requires optimistic locking. Retry only the conflicted URN's branch on conflict instead of the whole batch.
- `ENTITY_WRITE_LOCK_BACKEND` (default `none`) — `none` | `hazelcast`: per-`(urn, aspect)` write gate. Requires optimistic locking.
- `ENTITY_WRITE_LOCK_ACQUIRE_TIMEOUT_SECONDS` (default `10`) — Bounds the write-lock acquire wait before proceeding lockless (CAS still guards).
- `ENTITY_WRITE_LOCK_LEASE_SECONDS` (default `300`) — Maximum gate hold before auto-release.
- `SYSTEM_UPDATE_ASSERTION_NOTE_MIGRATION_ENABLED` / `_BATCH_SIZE` / `_DELAY_MS` / `_LIMIT` — Tune the assertion-note aspect backfill.

## v1.7.0

Requirements:

- CLI / Python SDK: 1.7.0
- Helm Chart: 1.1.0

**Upgrade path / ZDU (zero-downtime upgrade):** You **must upgrade to [v1.6.0](#v160) before upgrading to v1.7.0** — do not skip 1.6.0. Deploy v1.6.0 with Helm chart **1.0.3**, let system-update complete, then upgrade to v1.7.0 with Helm chart **1.1.0**. Enable Elasticsearch/OpenSearch ZDU (`global.datahub.systemUpdate.zdu`) with the **1.1.0** chart on a subsequent OpenSearch/Elasticsearch version bump — not during the v1.6.0 install. See the [v1.6.0](#v160) ZDU notes for the server-side prerequisite detail.

### Breaking Changes

- **(GMS / object storage)** File upload/download configuration moved from `datahub.s3` to `datahub.objectStorage` in `application.yaml`. Environment variables are unchanged (`DATAHUB_BUCKET_NAME`, `DATAHUB_ROLE_ARN`, `DATAHUB_PRESIGNED_*_URL_EXPIRATION_SECONDS`, `DATAHUB_S3_ASSET_PATH_PREFIX`) and now bind under `datahub.objectStorage`. Deployments that override only the YAML path `datahub.s3.*` must switch to `datahub.objectStorage.*`. Quickstart defaults to local `file://` storage (`DATAHUB_OBJECT_STORAGE_URI`), which does not support presigned URLs; documentation file upload remains disabled unless S3 storage with credentials is configured. **Action:** update custom YAML overrides to `datahub.objectStorage`; for production file uploads set `DATAHUB_OBJECT_STORAGE_URI=s3://your-bucket` (or legacy `DATAHUB_BUCKET_NAME`) plus `DATAHUB_ROLE_ARN` or `AWS_REGION`/`AWS_ENDPOINT_URL`.

- **(GMS / Ebean transaction retries)** When a metadata write exhausts retries on a **retryable database transaction conflict** (SQLState `40001` / `40P01`, or MySQL vendor code `1213`), GMS now surfaces a stable conflict error instead of a generic 500. OpenAPI and Rest.li return **HTTP 503** with body fields `code: DATABASE_TRANSACTION_CONFLICT`, `retryable: true`, and a `Retry-After` header. GraphQL returns error extensions `code: 503` / `type: SERVICE_UNAVAILABLE` (same transient semantics; GraphQL HTTP status remains the usual GraphQL response). Non-deadlock retry exhaustion is unchanged (generic failure). Default `EBEAN_MAX_TRANSACTION_RETRY` is unset (`null`), which resolves to **3 retries → 4 total attempts** (`TransactionContext.DEFAULT_MAX_TRANSACTION_RETRY`). **Action:** Clients that previously retried or alerted on 500 for write failures should treat `DATABASE_TRANSACTION_CONFLICT` / GraphQL `SERVICE_UNAVAILABLE` as **retryable** (honor `Retry-After` when present). Optional knobs: `EBEAN_RETRY_BACKOFF_SQL_STATES`, `EBEAN_RETRY_BACKOFF_VENDOR_CODES`, `EBEAN_RETRY_INITIAL_BACKOFF_MS`, `EBEAN_RETRY_MAX_BACKOFF_MS`, `EBEAN_RETRY_AFTER_SECONDS` (OpenAPI/Rest.li `Retry-After` header). Micrometer counters `ebean.tx.transient_backoff` and `ebean.tx.transient_exhausted` are tagged with `path` (`ingest` / `delete`).

- **(Build / Python Docker)** The Gradle property `datahub.dependencies.python.uvProfile` has been replaced by two independent properties: `datahub.dependencies.python.uvDockerProfile` (Python Docker image builds) and `datahub.dependencies.python.uvInstallProfile` (runner-side Gradle `uv` installs). Both default to `default` (PyPI). Setting `pipExtraIndexUrl` no longer auto-switches the profile to `custom` — use `uvDockerProfile=custom` explicitly (and pass extras). Override locally with `UV_DOCKER_PROFILE` / `UV_INSTALL_PROFILE` or `-P`. See [developers.md](../developers.md#python-package-index-pypi). **Action:** replace any `uvProfile` / `ORG_GRADLE_PROJECT_datahub.dependencies.python.uvProfile` overrides with the new property names.

- **(Metadata Model / AI Context)** `aiContext` is now a first-class aspect on `metric`, `semanticModel`, and `schemaField` (PDL record `com.linkedin.common.AiContext`) instead of a nested field on `metricInfo` / `semanticModelInfo` / `semanticFieldAnnotation`. GraphQL clients must read `aiContext` from the entity root (and from `schemaFieldEntity`), not from nested info/annotation objects. Relationship-level `aiContext` on `SemanticModelRelationship` remains inlined. No external release has shipped the nested shape yet. **Action:** Re-ingest affected entities so `aiContext` is emitted as its own aspect; update any custom GraphQL queries/fragments that selected nested `info.aiContext` or `semanticFieldAnnotation.aiContext`.

- **(GMS / Structured Properties)** Creating a structured property is now rejected when its `qualifiedName` would collide with another property's Elasticsearch field name. Field names are derived by replacing `.` with `_`, so `certification.status` and `certification_status` both map to the field `certification_status`. Previously both could be created and would silently share (and clobber) the same search field; now `PropertyDefinitionValidator` fails the write both within a single batch and when the normalized field already exists in active entity-index mappings. The check looks at index mappings (not the primary-store definition catalog), so a definition that exists but is not yet mapped — for example during UpdateIndices/MAE lag, or when `ENABLE_STRUCTURED_PROPERTIES_HOOK=false` — may not be detected until the mapping appears; soft-deleted properties whose fields remain mapped still block colliding creates. Existing colliding properties are not retroactively rejected — at index-mapping time, colliding fields with identical mappings keep the property with the lexicographically smallest URN (logged as a warning), while colliding fields with different mappings are omitted entirely (logged as an error) to avoid an incorrect index type. `qualifiedName` remains immutable, so upserts to an existing property skip this check. **Action:** Choose `qualifiedName` values that remain distinct after `.`→`_` normalization. If you already have colliding properties, rename or remove all but one so the intended property is indexed.
- **(GMS / Structured Properties)** String-backed structured property values (`string`, `rich_text`, `date`, `urn`) are now rejected when their UTF-8 encoding exceeds the configured keyword max length (default **32,766 bytes**, Lucene's keyword term limit). Previously oversized values could be written to the primary store and then fail Elasticsearch / OpenSearch indexing with `max_bytes_length_exceeded_exception`. `StructuredPropertiesValidator` rejects those writes for GraphQL, OpenAPI, and MCP. STRING (and V3 RICH_TEXT) keyword mappings also set a byte-safe character `ignore_above` derived from that limit (`keywordMaxLength / 4`, default 8191) so already-stored oversized values skip inverted-index terms on reindex instead of failing the document. Configure via `STRUCTURED_PROPERTIES_KEYWORD_MAX_LENGTH` / `structuredProperties.keywordMaxLength`. **Action:** Shorten Text / Rich Text property values under the limit, or store large content as asset documentation. See the [feature guide limitations](../features/feature-guides/properties/overview.md#value-size-for-text-and-rich-text-properties).
- **(GMS / Structured Properties)** Optional `STRUCTURED_PROPERTIES_DROP_OVERSIZED_KEYWORD_VALUES_FROM_INDEX` / `structuredProperties.dropOversizedKeywordValuesFromIndex` (default **false**) lets oversized string-backed structured property values be written to primary storage while omitting them from Elasticsearch / OpenSearch documents. With the default, writes still 422 as above. GraphQL and OpenAPI reads still return the stored value; search and filters will not. Set this on GMS, MAE, and any standalone MCE consumer (proposed validation can run there when `ALTERNATE_MCP_VALIDATION` is enabled), then restart. **Action:** Enable only if you must ingest values larger than the Lucene keyword limit (for example internal payloads that are not meant to be searched). Prefer moving large content off structured properties.
- **(GMS / View Authorization)** When `VIEW_AUTHORIZATION_ENABLED=true`, entity types are now **restricted by default**. The previous `VIEW_RESTRICTED_ENTITY_TYPES` allowlist is replaced by a registry baseline (`viewUnrestricted: true` on entities in `entity-registry.yml`) plus optional `VIEW_UNRESTRICTED_ENTITY_TYPES` / `_ADD` / `_REMOVE` overlays. Empty `VIEW_UNRESTRICTED_ENTITY_TYPES` keeps the registry baseline; a non-empty value replaces it. Stock `_ADD` covers the previous unrestricted set **minus** types already flagged in the registry (so the effective list stays the same; types already on the baseline are not re-listed). **`document`, `schemaField`, and `container` are not on stock unrestricted overlays** — they are view-restricted by default when view authorization is enabled (`container` is no longer `viewUnrestricted` in the registry). GraphQL container loads use field-strip redaction (`AuthorizationUtils.restrictEntity`) when the actor lacks View Entity Page; the hierarchy cache continues to store real URNs only. Shared authorization utilities enforce these rules across GraphQL, OpenAPI, and RestLi. The former restricted catalog types (`dataset`, `dashboard`, `chart`, ML entities, pipelines, glossary, `domain`, `dataProduct`, `notebook`, `dataProcessInstance`, `dataHubView`, `query`, `tag`) remain restricted. **Action:** Ensure domain-scoped (or other) View Entity Page policies cover containers you still want users to open. Do not re-add `document` / `schemaField` / `container` via `VIEW_UNRESTRICTED_ENTITY_TYPES_ADD` unless you intentionally want them to bypass view checks. On self-hosted OSS this gates entity pages / post-search masking only — OSS does **not** get Cloud query-time search pushdown.
- **(GMS / Documents)** Document view authorization and DocumentService privilege checks now apply across GraphQL, OpenAPI, and RestLi. Document privileges follow standard entity CRUD with `MANAGE_DOCUMENTS` as an additional allowance: CREATE accepts `CREATE_ENTITY` / `EDIT_ENTITY` / `MANAGE_DOCUMENTS`; UPDATE accepts `EDIT_ENTITY` / `MANAGE_DOCUMENTS`; DELETE accepts `DELETE_ENTITY` / `MANAGE_DOCUMENTS`. UPSERT/UPDATE-like writes against a nonexistent document URN are authorized as CREATE; writes against an existing document URN are authorized as UPDATE. Bridge documents additionally inherit VIEW (READ only) from the source entity when they have the `Bridge Document` subtype, a `bridge-*` ID, and resolvable source metadata; an unresolvable source fails closed unless direct document access already allowed the request. UPDATE and DELETE never inherit from the bridge source. **Action:** Grant document CREATE/EDIT/DELETE entity privileges or `MANAGE_DOCUMENTS` as needed; ensure readers have View Entity / Get Entity (or `MANAGE_DOCUMENTS`); do not rely on document unrestricted fail-open.
- **(UI / Lineage)** The `LINEAGE_GRAPH_V2` and `LINEAGE_GRAPH_V3` feature flags (GMS environment variables) have been removed, along with the older lineage graph visualizations they gated. DataHub now always renders the latest lineage graph experience. **Action:** if you set `LINEAGE_GRAPH_V2` or `LINEAGE_GRAPH_V3` in your GMS environment or Helm values, remove them — they are no longer recognized. There is no longer a way to switch back to the previous lineage visualizations.

- **(Usage metrics)** The report-driven MCP usage metric was renamed from `mcp_queries` to `mcp_query` to match the `mcp_query` usage operation. Aggregated usage rows and the Micrometer counter (`datahub.usage.mcp_query`) use the new name. **Action:** update any dashboards, alerts, or consumers that filter on `metric_name=mcp_queries` or scrape `datahub.usage.mcp_queries`.

- #18693 **(GraphQL / Forms)** The `batchAssignForm` and `batchRemoveForm` mutations now read and write in batches rather than once per entity, which changes how they behave when part of a batch fails. Previously, if an entity's form state could not be read, that entity was silently skipped, the rest of the batch was applied, and the mutation still returned `true` — callers had no way to tell anything had been dropped. Now such a failure is reported as an error and no entity in the batch is modified. Likewise, a failed write no longer leaves a partially-applied batch: proposals are ingested together, so a failure leaves them untouched instead of updating some entities and not others. When one of the supplied entity urns does not exist, the error now lists every missing urn instead of only the first one found. Successful calls are unchanged, and both mutations remain idempotent. **Action:** none if you already treat a GraphQL error as "retry the whole call". If you relied on a `true` response meaning every entity was updated, note that this was never guaranteed — the mutation still returns `true` for entities that were no-ops (already assigned, or form not present on remove) — but errors are now raised in cases that previously passed silently, so a call that appeared to succeed may now surface a real failure that needs fixing before retrying.

- #14911 **(Spark lineage)** The `acryl-spark-lineage` agent now bundles **OpenLineage 1.50**, which enables OpenLineage's built-in **dataset-name trimmers** by default. These automatically strip common partition directories (`key=value`, date dirs like `year=2024/`, `yyyy/MM/dd`, `yyyyMM`) from filesystem/object-store dataset names. The plugin **disables them automatically when you already configure DataHub path trimming** (`path_spec_list` or `file_partition_regexp`), so those users are unaffected. But recipes with **neither** configured now pick up the upstream auto-stripping, so **dataset URNs for partitioned file/object-store paths change** (the partition segment is dropped) and lineage edges to the old, un-stripped URNs can orphan. **Action:** if you rely on the previous partition-inclusive URNs, either configure `path_spec_list` / `file_partition_regexp` for the affected platforms, or set `spark.datahub.metadata.dataset.openLineageTrimmersEnabled=false` to restore the pre-1.50 naming.

- **(ingest/doris)** A `database` written as `catalog.database` (for example `iceberg_catalog.db_ods`) is now read as a catalog plus a database rather than as one database name. Previously the whole string was passed through as the database, so datasets were emitted as `iceberg_catalog.db_ods.<table>`; they are now emitted as `db_ods.<table>`, and `database_pattern` matches the short database name (`db_ods`) instead of the qualified one. **Action:** Only recipes that set `database` (or `catalog`) to a qualified `catalog.database` value are affected — plain database names are unchanged. On the first run after upgrading, those datasets move to new URNs: with stateful ingestion enabled the old `catalog.database.<table>` entities are soft-deleted and re-created under the short name; without it they remain as orphans and need removing manually (for example `datahub delete --platform doris --env PROD` scoped to the affected datasets, or the DataHub UI). If you ingest the same database names from more than one catalog, set `platform_instance` to the catalog name so the short URNs do not collide.

- **(ingest/teradata)** When `convert_urns_to_lowercase` is enabled, the Teradata connector now also lower-cases **database container** URNs, not just dataset URNs. Previously datasets were lower-cased while their parent database containers kept the source casing, producing datasets parented under a container URN that did not match their own name. **Action:** This only affects deployments that explicitly set `convert_urns_to_lowercase: true` (the default is `false`). On the first run after upgrading, the database container URNs change from source-case to lower-case; with stateful ingestion enabled the old source-cased containers are soft-deleted and re-created lower-cased. No action is required for the default (`false`) configuration.
- #18181 **(Ingestion / Power BI, Mode)** Column-level lineage now preserves the **original casing** of upstream column names instead of lowercasing them. Previously the Power BI and Mode connectors emitted the upstream `schemaField` field path in lowercase (e.g. `orderid`) while the warehouse's schema kept its original casing (e.g. `OrderId`); because DataHub matches column-level edges case-sensitively, no column-level lineage rendered for any warehouse that stores columns in non-lowercase casing. The `schemaField` URNs emitted for Power BI and Mode column-level lineage will therefore change on the next ingestion. **Action:** none for most users — re-run ingestion and the previously-missing column-level edges will render. If you set `convert_column_urns_to_lowercase: true` on an upstream SQL source (e.g. MSSQL) as a workaround for the missing lineage, **remove it** so both sides preserve casing; leaving it enabled re-introduces the mismatch in the opposite direction. Note that `convert_lineage_urns_to_lowercase` no longer lowercases the column portion of the upstream URN (it still governs the dataset portion).

- #18367 **(Ingestion / BigQuery)** BigQuery now sources row count, size, and last-altered time from the supported `INFORMATION_SCHEMA.PARTITIONS` view instead of the undocumented `__TABLES__` Legacy SQL construct, which is unsupported by Google and may change or stop working without notice. `PARTITIONS` is dataset-scoped and free but covers base tables only, so the default stats change per entity type:

  - **Base tables:** unchanged, except **empty tables** (zero rows), which are absent from `PARTITIONS` and so lose their `lastModified` timestamp.
  - **External tables:** lose their `lastModified` timestamp (they are absent from `PARTITIONS`). Row count/size were never populated for external tables regardless, since BigQuery does not store their data.
  - **Views:** lose their `lastModified` timestamp (row count/size were never emitted for views).
  - **Snapshots:** lose their `lastModified` timestamp and their `rows_count` / `size_in_bytes` custom properties.

  Note that views and snapshots previously received these stats whenever profiling was enabled; that no longer happens by default, even with profiling on.

  **Action:** to restore the previous behavior for all entity types, set `use_legacy_table_stats: true` on the BigQuery source config. For base and external tables, this only takes effect when table stats are already being fetched (profiling enabled or `use_tables_list_query_v2: true`); for views and snapshots it applies regardless.

- **(GMS / Micrometer)** When `USAGE_AGGREGATION_ENABLED=true`, `datahub_request_count` is emitted from the in-memory usage aggregation flush (default every 60s), not per-request. The actor tag is `actor_class` (`regular`, `system`, `support`) instead of the former per-request `user_category` tag. `agent_class` and `request_api` label formats are unchanged. New tags: `usage_operation` on request and byte counters. New metrics: `datahub.usage.input_bytes`, `datahub.usage.output_bytes`, `datahub.usage.active_identities` (gauge: unique identities per `actor_class` in the flush window). Legacy JMX `requestContext_*` metrics are unaffected. Aggregation is **opt-in** (default off).

- **(Ingestion)** The built-in **`datahub` column-level classifier** (`DataHubClassifier`) has been removed from `acryl-datahub`, along with its `acryl-datahub-classify` dependency, which pinned `numpy<2` and an outdated spaCy stack and blocked dependency upgrades. The classification **framework** (the `Classifier` interface, the classifier registry, and the per-source orchestration) is retained, but no classifier is registered by default. Recipes that set `classification.enabled: true` (on Snowflake, BigQuery, Redshift, dynamodb, or any SQL source) without registering a replacement classifier now fail fast at startup with a message pointing here. Recipes that leave classification disabled (the default) are unaffected. **Action:** Remove the `classification` block from your recipe, or [register a custom classifier](../../metadata-ingestion/docs/dev_guides/classification.md#bring-your-own-classifier). If you still need the built-in classifier, pin the last release that ships it: `pip install 'acryl-datahub==1.6.0.5'`.

- #18014 **(Airflow / Dagster / Prefect / Great Expectations plugins)** The default emit mode changed from synchronous to **ASYNC** to reduce GMS load at high volume. With async, `emit()` no longer raises on a rejected write and there's no read-after-write guarantee. The Python SDK, CLI, and DataHub Actions defaults are unchanged. **Action:** to restore the previous behavior (`SYNC_PRIMARY`), set `[datahub] emit_mode = SYNC_PRIMARY` in `airflow.cfg` (Airflow), `emit_mode: SYNC_PRIMARY` on the Dagster source config, `emit_mode=EmitMode.SYNC_PRIMARY` on the Prefect `DatahubEmitter` block, or `emit_mode: SYNC_PRIMARY` on the Great Expectations `DataHubValidationAction` config.
- **(GMS / Logical Models)** Linking a physical dataset to a logical parent now requires **Edit Entity** on both the **child dataset** (whose `logicalParent` aspect is written) and the **proposed parent** dataset. Clearing a logical parent requires **Edit Entity** on the child only. The [logical models feature guide](../features/feature-guides/logical-models/overview.md) previously stated only the child was checked; enforcement now matches [metadata policies](../authorization/policies.md#logical-parent-logicalparent-aspect). **Action:** Grant **Edit Entity** on logical parent datasets to principals who create or change logical-parent links, or update policies so those operations succeed.

- #17733 **(Ingestion / Omni)** The `max_requests_per_minute` config field has been removed. Rate limiting is now handled server-side via 429 responses with automatic exponential-backoff retry. Concurrency is controlled by the new `max_workers` field (default: 4). **Action:** Remove `max_requests_per_minute` from your Omni recipe if present; adjust `max_workers` to control parallelism.

- #17852: **(Ingestion framework)** Workunit processor helper functions have been removed and replaced with `WorkunitProcessor` classes. If you were directly calling these functions in custom code, you must update to use the processor class API. **Migration:** Import the processor class, create a `WorkunitProcessorContext`, instantiate the processor via `Processor.create(ctx)`, and call `.process(stream)`. Additionally, some processors have been renamed to follow a consistent naming convention:

  **Renamed processors (old → new):**

  - `AutoFixDuplicateSchemaFieldPathsProcessor` → `ValidateDuplicateSchemaFieldPathsProcessor`
  - `AutoFixEmptyFieldPathsProcessor` → `ValidateEmptySchemaFieldPathsProcessor`
  - `StaleEntityRemovalProcessor` → `AutoStaleEntityRemovalProcessor`

  **Removed standalone functions (use processor classes instead):**

  - `auto_status_aspect()` → Use `AutoStatusAspectProcessor` from `datahub.ingestion.workunit_processors.auto_status_aspect`
  - `auto_workunit_reporter()` → Use `AutoWorkunitsReporterProcessor` from `datahub.ingestion.workunit_processors.auto_workunits_reporter`
  - `auto_lowercase_urns()` → Use `AutoLowercaseUrnsProcessor` from `datahub.ingestion.workunit_processors.auto_lowercase_urns`
  - `auto_materialize_referenced_tags_terms()` → Use `AutoMaterializeReferencedTagsTermsProcessor` from `datahub.ingestion.workunit_processors.auto_materialize_referenced_tags_terms`
  - `auto_fix_duplicate_schema_field_paths()` → Use `ValidateDuplicateSchemaFieldPathsProcessor` from `datahub.ingestion.workunit_processors.validate_duplicate_schema_field_paths`
  - `auto_fix_empty_field_paths()` → Use `ValidateEmptySchemaFieldPathsProcessor` from `datahub.ingestion.workunit_processors.validate_empty_schema_field_paths`
  - `auto_browse_path_v2()` → Use `AutoBrowsePathV2Processor` from `datahub.ingestion.workunit_processors.auto_browse_path_v2`
  - `auto_incremental_lineage()` → Use `AutoIncrementalLineageProcessor` from `datahub.ingestion.workunit_processors.auto_incremental_lineage`
  - `auto_incremental_ownership()` → Use `AutoIncrementalOwnershipProcessor` from `datahub.ingestion.workunit_processors.auto_incremental_ownership`
  - `auto_incremental_properties()` → Use `AutoIncrementalPropertiesProcessor` from `datahub.ingestion.workunit_processors.auto_incremental_properties`
  - `auto_patch_last_modified()` → Use `AutoPatchLastModifiedProcessor` from `datahub.ingestion.workunit_processors.auto_patch_last_modified`

  **Example migration:**

  ```python
  # OLD (removed):
  from datahub.ingestion.workunit_processors.auto_status_aspect import auto_status_aspect
  result = list(auto_status_aspect(stream))

  # NEW (required):
  from unittest.mock import MagicMock
  from datahub.ingestion.api.workunit_processor import WorkunitProcessorContext
  from datahub.ingestion.workunit_processors.auto_status_aspect import AutoStatusAspectProcessor

  ctx = WorkunitProcessorContext(
      source_report=report,
      pipeline_context=MagicMock(),
      source_config=config,
      platform="myplatform"
  )
  processor = AutoStatusAspectProcessor.create(ctx)
  result = list(processor.process(stream))
  ```

  **Naming convention:** Processors follow a consistent pattern: `Auto*Processor` (enrichment), `Validate*Processor` (validation/cleanup), `Ensure*Processor` (constraint enforcement). See `WorkunitProcessor` base class documentation for details.

- **(GMS rate limiting)** Renamed `rateLimits.defaultRetryAfterSeconds` / `RATE_LIMITS_DEFAULT_RETRY_AFTER` to `minRetryAfterSeconds` / `RATE_LIMITS_MIN_RETRY_AFTER`. The value is now the **minimum** `Retry-After` floor; endpoint (token-bucket) denials may return a longer wait derived from Bucket4j refill timing. Added `retryAfterJitterPercent` / `RATE_LIMITS_RETRY_AFTER_JITTER_PERCENT` (default `10`) to spread endpoint retry timing. **Action:** update env vars and external rate-limit YAML if you set the old names; capacity denials still use the flat minimum.

- **(GMS rate limiting)** The rate-limit policy file is now loaded by Spring as a property source (`@PropertySource`) rather than a custom loader, so its `${ENV:default}` placeholders resolve and it binds under `datahub.gms.rateLimits.*`. **Breaking:** `RATE_LIMITS_CONFIG_FILE_ENABLED` and `RATE_LIMITS_CONFIG_JSON` are removed; `RATE_LIMITS_CONFIG_FILE` is now a Spring resource URI and must include a scheme — use `file:/etc/datahub/rate-limits.yaml`, **not** a bare path, or the override is silently ignored and the bundled defaults load; and an external policy file must use the full `datahub.gms.rateLimits:` key path, not a bare `rateLimits:` fragment. **Action:** if you set any of these, migrate before upgrading — drop `RATE_LIMITS_CONFIG_JSON` and `RATE_LIMITS_CONFIG_FILE_ENABLED` (no longer read), add the `file:` prefix to `RATE_LIMITS_CONFIG_FILE`, and re-root any mounted policy file under `datahub.gms.rateLimits:`. A `RATE_LIMITS_CONFIG_FILE` value without a scheme now logs a WARN at startup.

- **(Ingestion / Airflow plugin) Dropped support for Airflow 2.x.** `acryl-datahub-airflow-plugin` now requires Airflow 3.0+. The package's `apache-airflow` floor is bumped to `>=3.0.0`. The legacy standalone `openlineage-airflow` package is no longer used at all — the plugin always uses `apache-airflow-providers-openlineage`, which is now an unconditional dependency (`>=2.1.0` — the version that added Airflow 3 listener support). Drop `openlineage-airflow` from your constraints if it was pinned. The `[airflow2]` install extra is gone; `[airflow3]` is retained as a backward-compatible no-op (it installs the same as the bare package), so existing `pip install 'acryl-datahub-airflow-plugin[airflow3]'` commands keep working. The `taskinstance` value for `datajob_url_link` (an Airflow 2-only URL format) is no longer accepted; use `tasks` (default) or `grid`. The `patch_snowflake_schema` config option has been removed — it patched a Snowflake schema bug in the deprecated `openlineage-airflow` `SnowflakeExtractor` and has no effect under the OpenLineage provider, which handles Snowflake schema resolution natively; remove the setting from `airflow.cfg` if present (it is silently ignored). If you are still on Airflow 2.7–2.10, pin `acryl-datahub-airflow-plugin <= 1.6.0` (the last release with Airflow 2 support) — see the [compatibility section in the Airflow integration docs](../lineage/airflow.md#compatibility) for the full version ladder.

- #17536: **(prefect-plugin)** The `datahub-prefect` package now requires **Prefect 3.x** (`>=3.0.0,<4.0.0`); Prefect 2.x is no longer supported. The Prefect entry point group also changed from `prefect.block` to `prefect.collections` to match Prefect 3's plugin discovery. **Action:** Upgrade Prefect to 3.x and re-register the DataHub block (`DatahubEmitter`) before upgrading the plugin.

- **(Ingestion / PowerBI Report Server)** The `chart_pattern` config field has been removed from the `powerbi-report-server` source. If your recipe sets `chart_pattern`, ingestion will log a deprecation warning. **Migration:** remove `chart_pattern` from your recipe — chart-level filtering is not yet implemented for this connector.

- **(Docker / local development)** Removed legacy root-level Docker Compose files (`docker/docker-compose*.yml`), shell scripts (`docker/quickstart.sh`, `docker/dev*.sh`, `docker/nuke.sh`), and old generated quickstart bundles under `docker/quickstart/` (except `docker-compose.quickstart-profile.yml`). **Migration:** use `datahub docker quickstart` for CLI installs; use `./gradlew quickstartDebug` or `scripts/dev/datahub-dev.sh start` for contributors; use `datahub docker nuke`, `./gradlew quickstartDebugNuke`, or `scripts/dev/datahub-dev.sh nuke` for teardown; customize installs from `docker/quickstart/docker-compose.quickstart-profile.yml` or profiles in `docker/profiles/`.

- **Docker image tags (`:head` removed, `:quickstart` and `:sha-*` added):** The floating `:head` tag is no longer published to Docker Hub because images were tagged per-service at different times, so `:head` often referred to a mixed set of commits. **Action for Docker Compose / local quickstart:** use `DATAHUB_VERSION=quickstart` (or `datahub docker quickstart --version head`, which resolves to the `quickstart` tag via the version manifest). Immutable `sha-<short_sha>` tags are published during the coordinated depot bake on `master`; the `:quickstart` tag is updated only after the full image matrix passes smoke tests, so all services move together. **Action for Kubernetes / Helm / production:** pin an immutable tag — a release (`v*`) or a commit tag `sha-<7-char short SHA>` (e.g. `sha-38960ae`). Do not use `quickstart` in cluster deployments; it can change on the next green `master` build. Bare short SHA tags (`:abc1234`) are now prefixed: use `:sha-abc1234`. Old CLIs using `--version head` continue to work when they load an updated [`quickstart_version_mapping.yaml`](https://github.com/datahub-project/datahub/blob/master/docker/quickstart/quickstart_version_mapping.yaml) with `docker_tag: quickstart` under the `head` key.

- #17376: **(Ingestion / Hex)** Hex Components are now ingested as **Chart** entities instead of **Dashboard** entities. A Hex Component defines its own visualisation that importing projects cannot override, so it maps to a Chart (analogous to a Looker `Look` or a PowerBI `Tile`), with the project remaining a Dashboard that links to its Components via `DashboardInfo.charts`. **Migration:** if you ran the old version with stateful ingestion enabled, stale-entity removal soft-deletes the pre-existing legacy `Dashboard`-typed Components on the next run in most cases. Because every Component changes URN type, a component-heavy workspace can exceed the stale-removal fail-safe (`stateful_ingestion.fail_safe_threshold`, default 75%), in which case raise the threshold or perform a one-time bulk cleanup via the DataHub UI or CLI. Either way, Component URNs change entity type, so any saved views, glossary/tag/ownership assignments, and policies that targeted the old Dashboard-typed Component URNs **will be lost and must be manually reapplied** to the new Chart URNs.

- #17443 **(Ingestion / MongoDB)** AWS DocumentDB can now be ingested as its own data platform. The MongoDB source has a new opt-in config field `platform` (default `mongodb`). Set `platform: documentdb` together with `hostingEnvironment: AWS_DOCUMENTDB` to emit entities under the new `documentdb` data platform URN instead of `mongodb`; setting `platform: documentdb` with any other hosting environment is rejected at config validation time. The default is unchanged, so existing recipes continue to emit `mongodb` URNs even when pointed at AWS DocumentDB. If enabled on an existing recipe, both the dataset URNs and the database-level container URNs will change, and the stale `mongodb` entities will need to be cleaned up via stateful ingestion (if enabled) or manual soft-delete.

- **(GMS / Secrets)** `SECRET_SERVICE_CALLER_GUARD_MODE` now defaults to **`ENFORCE`** (was effectively unrestricted for human callers). Browser sessions and user Personal Access Tokens **can no longer** call `getSecretValues` or otherwise decrypt UI secrets through GraphQL. **Rollout (v1.7.0):** new deployments get `ENFORCE` by default; existing deployments should migrate before upgrading or set `AUDIT` during transition. **Action:** If you relied on admins or automation using a user PAT to read plaintext secret values via `getSecretValues`, migrate to [**datahub-actions**](../actions/actions/executor.md) with system client credentials (`DATAHUB_SYSTEM_CLIENT_ID` / `DATAHUB_SYSTEM_CLIENT_SECRET`) or set `SECRET_SERVICE_CALLER_GUARD_MODE=AUDIT` temporarily during rollout. Scheduled UI ingestion via **datahub-actions** is unaffected. See [Environment Variables](../deploy/environment-vars.md) and [Ingestion executor security](../docker/ingestion-executor-security.md).

- **(Java / Plugin API)** `SecretService.encrypt` and `SecretService.decrypt` no-context overloads are removed; use `encrypt(OperationContext, String)` and `decrypt(OperationContext, String)`. Custom GMS plugins or extensions that call `SecretService` directly must pass `OperationContext` from the request, or `null` for background jobs (allowed by the guard). With `ENFORCE`, `decrypt` throws `SecurityException` for human browser/mobile callers and callers other than trusted ingestion workers (**datahub-actions** in OSS).

- #17721: **(Ingestion / Snowplow)** The connector now fetches pipeline enrichments from the supported `pipelines/v1/{pipelineId}/enrichments` endpoint instead of the deprecated `resources/v1/.../configuration/enrichments` endpoint Snowplow is retiring. Because the new payload no longer returns the per-enrichment UUID, enrichment **DataJob URNs are now derived from the enrichment name** (e.g. `...,campaign-attribution)` instead of `...,07409eac-...)`. Existing enrichment DataJobs ingested under the old UUID-based URNs are re-created under the new name-based URNs on the next run. If stateful ingestion is enabled, the old UUID-based DataJobs are soft-deleted by stale-entity removal; otherwise they persist as stale DataJobs and must be cleaned up manually. No recipe changes are required.

- #18266 **(GraphQL / Dashboard.usageStats)** When `Dashboard.usageStats` is queried with the `metrics` field and **no `limit` argument**, the returned list of absolute usage-metric snapshots is now capped at **100** (previously up to 5000). This lets the absolute-metrics fetch batch across a page of dashboards into a single query instead of one per dashboard. Dashboards with 100 or fewer snapshots in the queried window are unaffected; those with more have their `metrics` list truncated to the 100 most recent. The daily `buckets` and the rolled-up `aggregations` are unchanged. **Action:** callers that need more than 100 absolute snapshots must pass an explicit `limit` to `usageStats(limit: ...)`.

- #18845: **(Metadata Model / Entity Registry)** Each directed relationship edge signature — `(source entity type, destination entity type, relationship name)` — may now be produced by **exactly one aspect** on that source entity. Multiple fields within the same aspect may still share a signature. The check runs when entity specs are built and again when registries are merged at GMS startup, including custom / plugin entity registries. Plugin relationship-edge uniqueness failures are never soft-ignored, even when `IGNORE_FAILURE_WHEN_LOADING_ENTITY_REGISTRY_PLUGIN` is true. **Action:** If you ship a custom or plugin entity registry that declares the same edge signature from two different aspects on one source type, consolidate those fields onto a single aspect or rename the relationship before upgrading — otherwise GMS (or registry load) fails. See [Aspect ownership uniqueness](../what/relationship.md#aspect-ownership-uniqueness).

- #17982: **(Ingestion framework)** `acryl-datahub` now requires **SQLAlchemy 2.0** (`sqlalchemy>=2.0,<2.1`). The migration is all-or-nothing: SQLAlchemy resolves to a single version per environment, and some dialect drivers pin `SQLAlchemy<2`, so a mixed 1.4/2.0 install is not possible. **Action:** if you install `acryl-datahub` into a shared environment, make sure nothing else pins `SQLAlchemy<2`; if you maintain a custom ingestion source or transformer that uses SQLAlchemy directly, migrate it to the 2.0 API (wrap raw SQL in `text()`, pass bind parameters as a dict rather than keyword arguments, replace `Engine.execute()` with `engine.connect()`, and access result rows via `.mappings()` instead of `row["col"]`). The following sub-items are the user-visible consequences:

  - **Vertica driver changed.** The `vertica` source now uses the maintained `sqlalchemy-vertica-python` dialect (the previous dialect pinned `SQLAlchemy<=1.4.44`). **Action:** reinstall the `vertica` extra (`pip install 'acryl-datahub[vertica]'`) so the new driver is present.

  - **Postgres-family connections use `AUTOCOMMIT` by default.** The Postgres, TimescaleDB and CockroachDB sources now open their reflection, lineage, sampling and profiling connections with `isolation_level: AUTOCOMMIT`. Without it, SQLAlchemy 2.0 keeps a transaction open, so one failed statement (for example a permission error on one table) made every later query in the run fail with "current transaction is aborted". This also stops long runs from holding connections idle-in-transaction. To keep the previous behaviour, set `options: {isolation_level: "READ COMMITTED"}` in the recipe; an explicit `profiling.profiling_isolation_level` still applies to profiling.

  - **Postgres materialized views: no change.** They are still ingested as views. (SQLAlchemy 2.0 no longer includes them in its regular view listing, so the Postgres-family sources now list them separately.)

  - **Great Expectations plugin.** `acryl-datahub-gx-plugin` now allows SQLAlchemy 2.0 (`sqlalchemy>=1.4.39,<2.1`, matching `acryl-datahub`), so it can be installed alongside the SQL source extras. If you use Great Expectations 0.x dialect extras that still require `sqlalchemy<2` (for example GX's Snowflake, BigQuery or Redshift extras), install those in a separate environment from DataHub's SQL sources.

  - **Oracle native type labels.** `RAW` columns now report their length (for example `RAW(16)` or `RAW(2000)`), and `ROWID` columns report `ROWID` instead of an empty native type, so the `nativeDataType` shown for those columns changes on the next run. The DataHub column types, field paths and URNs are unchanged. No action is required, but the change may appear in schema history.

  - **DB2 native type labels.** The upgraded `ibm-db-sa` driver reports integer columns as `INT` instead of `INTEGER`, so the `nativeDataType` shown for those columns changes on the next run. The DataHub column type (`NumberType`), field paths and URNs are unchanged. No action is required, but the change may appear in schema history.

  - **ClickHouse column metadata.** With the upgraded `clickhouse-sqlalchemy` driver, timezone-aware `DateTime` columns are now typed as time columns (previously unknown), and primary-key columns are now marked as part of the key. Expect these to appear as schema changes on the next run.

  - **Unity Catalog / Databricks profiling** now requires the `databricks-sqlalchemy` dialect, which is pulled in automatically by the `databricks`/`unity-catalog` extras. No recipe change is required; just reinstall the extra.

### Known Issues

- **(GMS / schemaField domain & ownership mirroring)** Opt-in MCP side effects can copy a dataset's `domains` / `ownership` onto each of its `schemaField` entities (`MCP_SIDE_EFFECTS_SCHEMA_FIELD_ENABLED` plus `MCP_SIDE_EFFECTS_SCHEMA_FIELD_DOMAIN_ENABLED` / `MCP_SIDE_EFFECTS_SCHEMA_FIELD_OWNERSHIP_ENABLED`). While a sub-flag is on, dataset domain/ownership deletes cascade to the corresponding field aspects. **Changing a sub-flag (or the master flag) does not immediately rewrite historical fields** — ongoing writes use the new flag state, but existing inventory is reconciled by the `schemaFieldsFromSchemaMetadata` system-update step when a mirror flag is **enabled** (backfill). Turning a flag **off** stops further mirroring and does **not** delete leftover field aspects. **Note:** toggling flags back to a previously SUCCEEDED fingerprint does not re-run the job unless you use manual reprocess (`SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_REPROCESS=true`) or clear/modify that fingerprint's upgrade result — either is valid.

### Potential Downtime

- **(GMS / Structured Properties / search indices)** With both `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX=true` (the latter defaults to true), system-update `BuildIndices` reindexes entity search indices when an existing structured-property field's Elasticsearch type differs from the definition-driven target (for example `float` or `long` vs intended `double` for `urn:li:dataType:datahub.number`). Previously those mismatches were ignored because `structuredProperties` is `dynamic: true` and excluded from the normal mapping diff. Both flags are required. **Action:** Expect longer system-update runtime / search reindex on the first upgrade if any NUMBER (or other) structured-property fields were dynamically mapped to the wrong type. Set `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX=false` to skip type-mismatch reindex while leaving other structured-property system-update behavior intact. Ensure mappings reindex flags remain enabled as for other BuildIndices reindexes.

### Deprecations

- **(Assertions / Metadata Model + Ingestion)** `AssertionType.DATASET` and `DatasetAssertionInfo` are deprecated for new writes. External / self-reported assertions must use `AssertionType.CUSTOM` with expanded `CustomAssertionInfo` (optional structured fields: scope, aggregation, operator, parameters, fields, nativeType, nativeParameters). Native typed models (`FIELD`, `VOLUME`, `FRESHNESS`, `DATA_SCHEMA`, `SQL`) remain for assertions DataHub evaluates or schedules natively — do not use them for external self-reporting. `DatasetAssertionScope` remains the shared GraphQL / PDL enum name (same values); it is also used on `CustomAssertionInfo.scope`.

  **Ingestion sources (dbt, Great Expectations, YAML data contracts):** on the next run after upgrade, these writers emit `CUSTOM` instead of `DATASET` for the same checks. **Assertion URNs are unchanged** — GUID inputs do not include assertion type (dbt uses platform/name/instance[/env]; GX uses platform/nativeType/nativeParameters/dataset/fields; data contracts use contract/entity/check id). The writers fully upsert `assertionInfo`, replacing the legacy `datasetAssertion` payload with `customAssertion` on the existing assertion entity, while **run history (`assertionRunEvent`) is preserved**. No migration / rewrite job is required for identity or history. Assertions that are never re-ingested stay as stored `DATASET` aspects and continue to render via read-path compatibility until removed or overwritten.

  **Action:** No recipe changes required for dbt / GX. Switch custom writers to `upsertCustomAssertion` / SDK `client.assertions.sync_custom_assertion` (+ `reportAssertionResult`).

- **(Ingestion / Executor)** The `acryl-executor` package is retired. The execution engine it provided now ships inside `acryl-datahub` as `datahub.executor`, so UI-triggered ingestion and connection testing no longer need a separate package. Existing published `acryl-executor` versions remain on PyPI but will not receive further updates. If you set custom task types in the `executor` action's `task_configs`, the old `acryl.executor.execution.*` dotted paths still work but log a warning on every run and will stop working in a future release. **Action:** for most deployments, none — `acryl-datahub-actions[executor]` continues to install what it needs. If your `executor.yaml` names task types explicitly, change the `acryl.executor.` prefix to `datahub.executor.` (for example `acryl.executor.execution.sub_process_ingestion_task.SubProcessIngestionTask` becomes `datahub.executor.execution.sub_process_ingestion_task.SubProcessIngestionTask`).

- #17376: **(Ingestion / Hex)** Three recipe fields are removed and now emit a deprecation warning when set: `lineage_start_time`, `lineage_end_time`, and `datahub_page_size`. These belonged to the old lineage path that searched DataHub for Hex-tagged Query entities. Lineage now comes directly from the Hex REST API (the `queriedTables` API on Hex Enterprise workspaces, or SQL parsing of project/component cells on all workspaces), so these fields no longer have any effect. **Migration:** remove them from your recipe.

- #18133 **(Ingestion / BigQuery)** The `usage.start_time`, `usage.end_time`, and `usage.bucket_duration` recipe fields are deprecated in favor of the top-level `start_time`, `end_time`, and `bucket_duration` fields, which control the ingestion window for lineage, usage, and operations together. Previously, setting these fields only under `usage` had no effect at all — they were silently ignored, and only the default "last full day" window was ingested. **Behavior change:** if your recipe sets one of these fields only under `usage`, it will now actually take effect and be applied at the top level (with a deprecation warning logged); this may widen the range of data ingested. Since BigQuery usage ingestion scans audit logs, a wider window can increase query cost. **Action:** move `start_time`, `end_time`, and `bucket_duration` out of the `usage` block and set them at the top level of your recipe instead. Setting the same field in both places is now a configuration error.

- #18133 **(Ingestion / BigQuery)** The `usage.max_query_duration` recipe field is deprecated in favor of the top-level `max_query_duration` field. Unlike the time-window fields above, `max_query_duration` only takes effect with the older, legacy extraction path (`use_queries_v2: False`) — it has no effect on the default queries-v2 path either way. **Action:** move `max_query_duration` out of the `usage` block and set it at the top level of your recipe instead. Setting the same field in both places is now a configuration error.

- #18133 **(Ingestion / BigQuery)** `usage.format_sql_queries`, `usage.include_top_n_queries`, and `usage.queries_character_limit` now take effect when using the default queries-v2 extraction path (`use_queries_v2: True`); previously they were silently ignored on that path and only worked with the older, legacy extraction path. **Behavior change:** if your recipe already sets `usage.format_sql_queries: true`, DataHub will now actually reformat SQL queries before displaying them (this was silently skipped before). If you don't set these fields, nothing changes.

- #18133 **(Ingestion / BigQuery)** `usage.include_read_operational_stats` and `usage.apply_view_usage_to_tables` only work with the older, legacy extraction path (`use_queries_v2: False`) — the default queries-v2 path has no equivalent setting. Setting either to a non-default value while using queries-v2 now logs a warning explaining that it will be ignored.

### Other Notable Changes

- **(Docker / Python deps)** `datahub-actions` default app venv now applies `docker/snippets/ingestion/constraints.txt` via `UV_CONSTRAINT`. Floors include `setuptools>=80.10.1,<82` (CVE-2025-47273), `cryptography>=49.0.0` (CVE-2026-69249), and `msgpack>=1.2.1` (GHSA-6v7p-g79w-8964). Ingestion SDK `cryptography` raised to `>=49.0.0,<51.0.0`. Images also drop `pip/_vendor/bom.cdx.json` so scanners do not treat pip's vendored build-time SBOM pins as installed packages.

- **(GMS / schemaField MCP side effects + system update)** Optional nested flags under `metadataChangeProposal.sideEffects.schemaField` can mirror dataset `domains` and `ownership` onto schemaField entities (`MCP_SIDE_EFFECTS_SCHEMA_FIELD_DOMAIN_ENABLED` / `MCP_SIDE_EFFECTS_SCHEMA_FIELD_OWNERSHIP_ENABLED`, both requiring `MCP_SIDE_EFFECTS_SCHEMA_FIELD_ENABLED`). Defaults remain off. Enabling increases write fan-out (one MCP per column per mirrored aspect change) and can change DOMAIN / OWNER policy matches for schemaField URNs once those aspects are present.

  - **Backfill:** The non-blocking SystemUpdate step `GenerateSchemaFieldsFromSchemaMetadata` (`SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_ENABLED`) scans dataset `schemaMetadata`/`status`, builds RESTATE MCLItems stamped with `APP_SOURCE=SYSTEM_UPDATE`, and invokes post-MCP schemaField side effects (then async `ingestProposal`) — it does **not** rely on a no-op parent upsert. Enabling a mirror flag backfills mirrored aspects; disabling stops further mirroring and does **not** delete leftover field `domains`/`ownership`. Upgrade id is fingerprinted by the effective domain/ownership mirror flags (`schema-field-from-schema-metadata-v2-d{0|1}-o{0|1}`), so a **first-time** change to a new fingerprint schedules a fresh run on the next SystemUpdateNonBlocking. Keep the MCP flags consistent on GMS, MCE, and the upgrade job.
  - **Cycles / re-runs:** Toggling flags back to a combination that already SUCCEEDED (e.g. off → on → off, or on → off → on) does **not** re-run that fingerprint. To re-run the same fingerprint, either use **manual reprocess** (`SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_REPROCESS=true`) or clear/modify the stored `dataHubUpgradeResult` on the corresponding `urn:li:dataHubUpgrade:schema-field-from-schema-metadata-v2-…` entity so the step is no longer treated as SUCCEEDED/ABORTED. Both approaches are valid. See [Environment Variables](../deploy/environment-vars.md#schema-fields-configuration).

- **(Kafka / OAUTHBEARER)** Java service images (`datahub-upgrade` / system-update, GMS, MAE/MCE consumers, and the frontend) now ship `jose4j` 0.9.6 on the runtime classpath. Kafka's client library needs this for SASL/OAUTHBEARER JWT validation but does not package it ([KAFKA-20184](https://issues.apache.org/jira/browse/KAFKA-20184)). After the Kafka client upgrade in #13667 removed a transitive `kafka_2.13` dependency that previously pulled jose4j in, secured Kafka setups using `OAuthBearerLoginCallbackHandler` could fail system-update (and other producers) with `NoClassDefFoundError: org/jose4j/keys/resolvers/VerificationKeyResolver`. **Action:** none — existing `springKafkaConfigurationOverrides` for SASL_SSL + OAUTHBEARER keep working; no Helm config change is required.

- **(Assertions)** User-authored assertion notes are now stored in a dedicated `assertionNote`
  aspect, so ingestion sources can fully upsert `assertionInfo` without overwriting notes. A
  resumable system-update step copies existing embedded notes to the new aspect and leaves the
  deprecated `AssertionInfo.note` field readable as a fallback during migration. No action is
  required. Operators can tune the migration with
  `SYSTEM_UPDATE_ASSERTION_NOTE_MIGRATION_ENABLED`, `_BATCH_SIZE`, `_DELAY_MS`, and `_LIMIT`.

- #18395 **(Ingestion / Snowflake)** Snowflake Semantic Views can now be ingested as first-class `semanticModel` + `metric` + logical-`dataset` entities instead of a single dataset (subtype "Semantic View"), gated by `semantic_views.emit_semantic_model_entities`. Unset (default) auto-resolves — enabled on newer DataHub Cloud, off on OSS, older Cloud, and connectionless runs (e.g. file sink) unless the recipe sets it `true`; `false` always forces the legacy dataset. Servers that don't support the new entities, an unreadable Metrics probe, or an unparseable server version also fall back to the legacy dataset. **Action:** URNs change, so repoint links, tags, and automations from the old `urn:li:dataset:(...)` URNs to the new ones (old datasets are soft-deleted with stateful ingestion enabled, else cleaned up manually); `include_usage` is ignored in the new mode; and `semanticModel`/`metric` URNs carry no `env` (use a distinct `platform_instance` per environment), while the logical datasets remain ordinary dataset URNs that keep `env`. Separately, `include_queries: true` now emits query entities even when `include_usage: false` — in both modes.

- **(GMS / PostgreSQL write locking)** Aspect writes and hard-deletes on PostgreSQL now acquire row locks in a consistent primary-key order — `ORDER BY urn, aspect, version` on the `FOR UPDATE` reads, plus an up-front ordered lock in `deleteUrn`. This prevents lock-order deadlocks between a multi-row `FOR UPDATE` write (e.g. logical-model linking) and a concurrent hard-delete on overlapping rows, which previously surfaced as `RetryLimitReached: Failed to add after N retries`. PostgreSQL-only: on PostgreSQL the default plan can acquire `FOR UPDATE` locks in physical scan order, whereas MySQL/InnoDB already locks the primary-key `IN`-list in index order, so MySQL behavior is unchanged. A new opt-in `EBEAN_ENTITY_WRITE_ADVISORY_LOCK_ENABLED` (PostgreSQL-only, default `false`) additionally serializes concurrent writers to the same entity via a transaction-scoped `pg_advisory_xact_lock` (auto-released on commit). This is deadlock-ordering only, and it **blocks until the lock is released** against a concurrent hard-delete of the same entity — there is no Java-side timeout (`ENTITY_WRITE_LOCK_ACQUIRE_TIMEOUT_SECONDS` bounds only the Hazelcast gate, not this lock); set a Postgres `lock_timeout` if you need to bound it. It is not a herd/contention guard — use `ENTITY_WRITE_LOCK_BACKEND=hazelcast` for bounded, off-connection waits under a write thundering-herd. **Action:** none; the ordering fix is automatic on PostgreSQL and the advisory lock is opt-in.
- **(GMS / PostgreSQL write locking)** Aspect writes and hard-deletes on PostgreSQL now acquire row locks in a consistent primary-key order — `ORDER BY urn, aspect, version` on the `FOR UPDATE` reads, plus an up-front ordered lock in `deleteUrn`. This prevents lock-order deadlocks between a multi-row `FOR UPDATE` write (e.g. logical-model linking) and a concurrent hard-delete on overlapping rows, which previously surfaced as `RetryLimitReached: Failed to add after N retries`. PostgreSQL-only: on PostgreSQL the default plan can acquire `FOR UPDATE` locks in physical scan order, whereas MySQL/InnoDB already locks the primary-key `IN`-list in index order, so MySQL behavior is unchanged. A new opt-in `EBEAN_ENTITY_WRITE_ADVISORY_LOCK_ENABLED` (PostgreSQL only, default `false`) additionally serializes concurrent writers on the same `(urn, aspect)` pair via a transaction-scoped `pg_advisory_xact_lock` (auto-released on commit). Keying on `(urn, aspect)` — the actual CAS / `FOR UPDATE` conflict unit — means cross-aspect writers on the same URN do not serialize (no over-serialization of the common case); whole-entity ops like `deleteUrn` lock the entity's full aspect key-set so delete↔upsert safety is key-set overlap. `pg_advisory_xact_lock` **blocks until the holder's transaction commits/rolls back** — there is no Java-side acquire timeout for this lock (`ENTITY_WRITE_LOCK_ACQUIRE_TIMEOUT_SECONDS` bounds only the Hazelcast write gate, not this advisory lock). To bound the wait, set a PostgreSQL `lock_timeout` (e.g. `SET lock_timeout = '10s'` at the session/role level); on timeout Postgres aborts the waiting statement with `ERROR: canceling statement due to lock timeout` (SQLSTATE `55P03`). Whether that surfaces as a retryable conflict depends on the Ebean retry conflict classification (`EBEAN_RETRY_BACKOFF_SQL_STATES`) — the default classification covers deadlock states (`40001`/`40P01`) but not `55P03`, so a `lock_timeout` abort may end as `RetryLimitReached` unless `55P03` is added to `EBEAN_RETRY_BACKOFF_SQL_STATES`. **Action:** none; the ordering fix is automatic on PostgreSQL and the advisory lock is opt-in.

- **(GMS / MCE / System Update) Optional optimistic locking for aspect writes.** Set `OPTIMISTIC_LOCKING_ENABLED=true` independently on each process to replace `SELECT FOR UPDATE` with compare-and-set updates on `SystemMetadata.version` for Ebean storage. Legacy rows without a version use plain updates until a write stamps one; Cassandra ignores the flag. Optimistic conflicts use the existing configurable Ebean retry/backoff policy (`EBEAN_RETRY_*`, including `Retry-After`). **Action:** none; the flag defaults to `false`.
- **(GMS / MCE / System Update) Optional scoped retry + Hazelcast write gate for write thundering-herd mitigation.** Both require optimistic locking. `SCOPED_RETRY_ENABLED=true` retries only the conflicted URN's branch within the transaction on an optimistic-lock conflict, instead of re-running the whole batch (up to 3 in-transaction attempts per conflict, bounded to avoid compounding with the outer transaction retry; not separately configurable). `ENTITY_WRITE_LOCK_BACKEND=hazelcast` (`none` | `hazelcast`, default `none`) serializes concurrent writers of the same `(urn, aspect)` — the actual CAS conflict unit, so cross-aspect writers on the same URN don't serialize — _off the DB connection pool_ before they contend — the intended fix when DB connections are the bottleneck. It queues waiters in Hazelcast **before** they grab a DB connection (waiters hold zero pooled connections), whereas an in-transaction DB lock (the advisory, or MySQL `GET_LOCK`) pins a connection while blocked and so can't relieve pool exhaustion under a herd. It reuses the existing Hazelcast instance and activates whenever optimistic locking is on (independent of scoped retry; MySQL uses the gate only). On acquire timeout or a Hazelcast outage it degrades to lockless (CAS still guards). `ENTITY_WRITE_LOCK_ACQUIRE_TIMEOUT_SECONDS` (default `10`) bounds the acquire wait; `ENTITY_WRITE_LOCK_LEASE_SECONDS` (default `300`) auto-releases a lock held by a dead/hung holder. The Postgres `pg_advisory_xact_lock` above (`EBEAN_ENTITY_WRITE_ADVISORY_LOCK_ENABLED`) is a separate, independent option; when the Hazelcast gate is engaged the advisory lock is skipped to avoid double-locking (the gate degrades to lockless CAS on timeout/outage, not to the advisory — so the advisory is not a gate fallback). **Action:** none; all default off/`none`.

- **(GMS / MCE / System Update) Ebean transaction retry state clearing.** After a later retry attempt successfully commits or intentionally rolls back, transaction retry state is now cleared (`transactionContext.success()`), so a recovered conflict is not reported as retry exhaustion (`RetryLimitReached`). This is independent of optimistic locking. **Action:** none.

- **(Great Expectations plugin)** `acryl-datahub-gx-plugin` now allows `great-expectations>=0.17.15` (upper bound `<1.0.0` removed). GX 0.17/0.18 continues to use `datahub_gx_plugin.action.DataHubValidationAction`. GX Core 1.x uses the additive `datahub_gx_plugin.action_v1.DataHubValidationAction`. **Action:** Existing 0.x checkpoint configs are unchanged. For GX 1.x, instantiate the V1 action in Fluent Checkpoint `actions=[...]` (see the Great Expectations integration docs).

- **(GMS / System Update)** A new default-on, non-blocking system update, `BackfillDatasetAliases`, populates the system-owned `aliases` aspect for datasets created before that aspect existed. It scans Elasticsearch for datasets missing the alias, including soft-deleted ones, and emits metadata change proposals that the MCE consumer writes in batches; it never writes to the primary store directly. Because it is non-blocking it runs after startup and never delays GMS. It pages through the index without pausing by default; set `..._DELAY_MS` above zero to throttle it if the emit rate competes with normal write traffic. Configure with `SYSTEM_UPDATE_DATASET_ALIASES_ENABLED` (default `true`), `..._BATCH_SIZE` (`1000`), and `..._DELAY_MS` (`0`). Set `SYSTEM_UPDATE_DATASET_ALIASES_REPROCESS=true` to re-emit for every dataset after the job has already completed. **Action:** none required. If the system update job fails while this step is running, re-run it — no completion marker is written on failure, and the next run resumes from the last page it reached rather than starting over.
- **(GMS / Structured Properties)** System-update reindex detection now compares Elasticsearch field `type` for structured properties that already exist in both current and target mappings. This repairs indices where NUMBER properties were locked as `float`/`long` by dynamic mapping before an explicit `double` put-mapping landed. Requires both `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX=true` / `structuredProperties.typeMismatchReindexEnabled` (default `true`).

- **(GMS / View Authorization)** `schemaField` and `container` are view-restricted by default (not
  in the effective unrestricted defaults; `container` no longer has `viewUnrestricted: true` in the
  registry). **View Entity Page** on a schema field inherits from the parent dataset encoded in
  the schemaField URN (`urn:li:schemaField:(<datasetUrn>,<fieldPath>)`), then falls back to a direct
  grant on the column URN. This matches the existing logical-parent write candidate order.
  **OpenAPI and RestLi READ-by-URN** use the same parent-inheritance rules when REST API
  authorization is enabled, so GraphQL entity reads and OpenAPI/RestLi GET agree for the same actor
  and schemaField URN. GraphQL container entity loads and ParentContainers breadcrumbs use
  field-strip redaction (real `urn`/`name` may still appear). The entity-graph hierarchy cache
  remains unauthenticated (real URNs only). OSS has no Cloud search pushdown. Resource-scoped
  grants authorize GET-by-URN / entity-page VIEW; they do not by themselves unlock OpenAPI/RestLi
  list or scroll discovery on OSS.

- **(GMS / search defaults)** Default entity-type lists for GraphQL search, autocomplete, browse V2, and quick-filter priority are now configurable via `elasticsearch.search.*EntityTypes` (`value` / `add` / `remove`) and the matching `SEARCH_*_ENTITY_TYPES{,_ADD,_REMOVE}` environment variables. Stock YAML defaults match the former hardcoded GraphQL lists. An explicitly empty resolved list means GraphQL searches **no** entity types (it does not expand to all indices). Unknown registry names in these lists are soft-dropped with a warn at startup. See [Environment Variables](../deploy/environment-vars.md) and [Customizing Search](search.md#default-search-entity-types).

- **(Metadata Model / Semantic Model)** Logical datasets exposed by a `semanticModel` are now first-class `dataset` entities (with the `Semantic Model Dataset` subtype and a `semanticModelProperties` aspect) rather than an embedded `ModelDataset`/`SemanticField` record; per-field semantic metadata lives on `semanticFieldAnnotation`. The SemanticModel is a container (bounding box), not a lineage hop — see Deprecations for `semanticModelInfo.datasets` and the container-model migration.

- #18542 **(Ingestion / Redshift)** Multi-line queries are no longer silently dropped from lineage, usage, and query history. Redshift's system tables store query newlines as literal `\n` characters; the unified query-history feed passed this text to the SQL parser unchanged, so any formatted, multi-line query (most BI-tool, hand-written, and dbt/ELT SQL) failed to parse and was discarded without error. These queries are now parsed correctly. **No action required;** after upgrade, affected Redshift sources will capture substantially more lineage, usage, and query entities than before.

- #18727 **(Ingestion / Airbyte)** Stream namespaces are now recovered for connections read through Airbyte's Public API, which omits them from the connection payload. Previously every stream in such a connection fell back to the source connector's default schema, so datasets for streams in other schemas pointed at the wrong table. DataHub now reads the namespace from Airbyte's `/streams` endpoint (which reports namespaces from Airbyte 1.7.0 onwards) and only uses it when it is unambiguous; where several schemas expose a same-named stream and Airbyte does not say which is which, the namespace is left alone and a warning names the candidates. **Action:** none required, but affected datasets change URN — they move from `<database>.<default_schema>.<table>` to `<database>.<actual_schema>.<table>`. Expect new dataset entities on the next run, and soft-delete the stale ones (or enable stateful ingestion so they are marked removed automatically). On Airbyte versions with no `/streams` endpoint behaviour is unchanged, and the run now warns that stream metadata is unavailable.

- #18856 **(Ingestion / Airbyte)** A schema declared per table in the source connector's configuration (`tables[].schema`, used by SQL Server among others) now takes precedence over the connector's single schema-shaped configuration key. That key sometimes holds something that is not a schema at all — a database name, for instance — and it was overriding the per-table value, which then dropped the schema tier from the dataset URN entirely when it matched the database name. A new per-source `default_schema` under `sources_to_platform_instance` supplies a schema for deployments where neither Airbyte nor the connector configuration reveals one; it is only consulted as a last resort, so it can be left in place after an Airbyte upgrade. Runs also warn (`Stream Namespaces Not Reported`) when Airbyte describes a source's streams but reports no namespace for any of them, which is what pre-1.7.0 Airbyte does. **Action:** none required, but datasets that were missing a schema tier change URN — they move from `<database>.<table>` to `<database>.<schema>.<table>`. Expect new dataset entities on the next run, and soft-delete the stale ones (or enable stateful ingestion so they are marked removed automatically).

- **(GMS / search)** **Data Products are now a first-class search filter and facet on their member assets.** Data Product membership remains authoritative on the Data Product side (`dataProductProperties.assets`), but member assets previously carried no data-product field: a `dataProduct` search filter matched nothing (even combined with other filters), and the Data Product facet never appeared in search. A new asset-side `dataProducts` aspect (`array[DataProductAssociation]`, searchable fields `dataProduct` and `isDataProductOutputPort`, `addToFilters`) is kept in sync by `DataProductAssetsSideEffect` whenever a Data Product's asset list changes, so filtering by Data Product composes with any other filter and the facet is returned automatically. Like `domains`, the Data Product URN is included in default free-text search (`queryByDefault`) on member assets. Existing memberships are populated by the ZDU / `MigrateAspects` sweep when `dataProductProperties` schemaVersion advances (v1→v2 via `DataProductPropertiesMigrationMutator`); set `REPROCESS_DATA_PRODUCT_ASSETS=true` to force a re-upsert resync if drift is observed (heals missing ADDs and stale REMOVEs via search). Hard-delete of a Data Product (or DELETE of `dataProductProperties`) scrubs the asset-side aspect. `MCP_SIDE_EFFECTS_DATA_PRODUCT_ASSETS_MAX_FANOUT` (default `500`) controls the batch size for reading existing asset-side `dataProducts` during sync and for search scroll pages during reprocess; all unsynced ADD patches for a commit are emitted in one side-effect pass (apply is Kafka-batched at 500). Very large memberships (tens of thousands of assets) mean a larger one-shot memory/Kafka wave on migrate or reprocess. REMOVE patches from delete are not capped. **Action:** for pre-existing memberships, run `system-update` with MigrateAspects enabled (`SYSTEM_UPDATE_MIGRATE_ASPECTS_ENABLED=true` or `ZDU_STAGE_20=true`, as in quickstart); newly created or edited memberships sync live with no action. New env vars: `MCP_SIDE_EFFECTS_DATA_PRODUCT_ASSETS_ENABLED` (default `true`), `MCP_SIDE_EFFECTS_DATA_PRODUCT_ASSETS_MAX_FANOUT` (default `500`), `REPROCESS_DATA_PRODUCT_ASSETS` (default `false`), and `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_BATCH_SIZE` (default `1000`).
- **(GMS / search indexing)** Analyzed-text search fields (`@Searchable(fieldType=TEXT / TEXT_PARTIAL / WORD_GRAM)`) now guard their keyword surfaces with a **byte-safe `ignore_above` (8191 characters, i.e. 32766 ÷ 4)** instead of `32766`. The Elasticsearch/OpenSearch `ignore_above` limit is counted in characters while Lucene's hard 32,766-byte per-term limit is counted in bytes, so a multi-byte value could previously slip past `ignore_above` and still be rejected — dropping the **entire document** from the search index (its tokenized `.delimited` sub-field, which has no per-term limit and is what full-text queries target, indexes the value in full regardless). This is applied as an in-place mapping update, so **no reindex is required**; documents previously dropped by this limit are re-indexed on their next write. The only behavioral change is that exact-match/sort/aggregation on the keyword parent of a TEXT field is now skipped above 8191 characters rather than 32766 — irrelevant for the long-form content these fields hold.
- #14911 **(Spark lineage)** **Apache Spark 4.x is now supported.** The agent is verified to attach and emit lineage on Apache Spark 4.0.0 via a dedicated compatibility smoke test (`sparkSmoke4Test`). Spark 4 requires Scala 2.13 + Java 17, so use the Scala 2.13 build of the agent (`io.acryl:acryl-spark-lineage_2.13`); the Scala 2.12 build continues to target Spark 3.x. No recipe changes are required.

- #18102 **(Ingestion framework)** Oversized `queryProperties` aspects no longer fail ingestion runs. The `EnsureAspectSizeProcessor` size guard for `queryProperties` was fixed to measure serialized (JSON) size correctly instead of comparing a raw character count against a byte-based target — the previous unit mismatch caused the guard to give up and emit oversized aspects, which GMS then rejected with a `400 Cannot parse request entity`, failing the run after enough rejections. This most often affected Snowflake sources with `include_queries` enabled against accounts with heavy temp-table query flows (e.g. Hightouch), but applies to any SQL connector that emits query entities. **No action required;** oversized statements are now truncated (with a warning) rather than failing the run.

- #17963 **(Ingestion / Glue)** Lake Formation resource links (which are schemaless pointers in the catalog) now have their schema populated from the owning table so their columns are visible on the ingested dataset. This is controlled by a new `resolve_resource_link_schema` flag, which **defaults to `true`**. The owning table's schema is read from DataHub first (no AWS call when that account is already ingested) and otherwise via a cross-account `glue:GetTable` on the target. **If you ingest a catalog that contains resource links**, after upgrade the connector may issue new cross-account `glue:GetTable` calls and, for any shared table you lack `glue:GetTable` on, emit a warning (the link still ingests, schemaless, and remains reachable through its upstream lineage edge — the run does not fail). **Action:** grant `glue:GetTable` on the shared tables to populate their schemas, or set `resolve_resource_link_schema: false` to keep resource links schemaless as before.

- #17962 **(Spark lineage)** `spark.datahub.metadata.dataset.file_partition_regexp` now also applies to bare-namespace filesystem datasets (`file`, `dbfs`) that previously bypassed partition stripping. This makes behavior consistent with scheme-based FS paths (`s3://`, `hdfs://`, …) and is arguably a bugfix, but **if you have set `file_partition_regexp`**, the emitted dataset URNs for `file`/`dbfs` sources will change (the partition segment is now stripped), so lineage edges to the old, un-stripped URNs can orphan. **Action:** only affects opted-in users — if you rely on the previous `file`/`dbfs` URNs, unset `file_partition_regexp` or re-point downstream lineage to the new (partition-stripped) URNs. Recipes that leave `file_partition_regexp` unset are unaffected (byte-identical output).

- #17617 **(Ingestion / Tableau)** `lineage_overrides.platform_override_map` is now applied to the body of the generated URN, not just to its platform stamp. Previously, an override that crossed naming tiers — most commonly `presto` → `athena`, since Tableau models Athena connections as presto with a hive catalog — produced a URN stamped with the target platform but shaped like the source platform (`catalog.schema.table` rather than `schema.table`). Those URNs never matched what the target platform's own ingestion source emits, so the lineage edges resolved to nothing and no error was raised. **If you use `lineage_overrides` to remap a three-tier platform to a two-tier one**, the emitted upstream URNs change after upgrade and lineage starts resolving. (Overrides in the other direction are unchanged: a two-tier connection has no catalog to fill a three-tier target's first segment, so those URNs stay two-part and the catalog has to come from `platform_instance_map`.) The old URNs were already dangling, but DataHub will have auto-created stub entities for them and lineage now points away from those stubs. **Action:** none for lineage itself. If anyone hand-applied tags, documentation, or ownership to one of those stub datasets, that metadata stays behind on the now-orphaned stub — move it to the real dataset and soft-delete the stub. Recipes without `lineage_overrides`, and overrides between platforms of the same tier, are unaffected.

- #18001 **(Ingestion / Redshift)** `table_pattern` is now applied to SQL-parsing-derived lineage and usage, not just to the catalog walk. Previously, lineage/usage/query entities produced by the SQL parsing aggregator were emitted for all tables regardless of `table_pattern`; they are now filtered consistently with the other SQL connectors (Snowflake, BigQuery, Databricks). The default `table_pattern` allows everything, so most setups are unaffected. **If you set `table_pattern`** and relied on lineage/usage edges to excluded tables, widen the pattern to keep them.

- #18001 **(Ingestion / Redshift)** The per-user `userEmail` field in Redshift dataset usage statistics (`DatasetUserUsageCounts`) is no longer populated. Redshift's catalog only stores usernames, so this email was previously synthesized as `<username>@<email_domain>` and carried no information beyond the user's CorpUser URN. That URN is unchanged, so user attribution and ownership links are unaffected. **No action required;** if you relied on the synthetic email, derive it from the user URN plus your `email_domain` setting. (This is a side effect of Redshift usage now flowing through the standard SQL-parsing usage aggregator. A new opt-in `include_column_usage_stats` config additionally enables column-level usage statistics.)

- #18065 **(Ingestion / Redshift)** The Redshift connector now emits per-query popularity statistics (`queryUsageStatistics`) on Query entities, matching Snowflake, BigQuery, and Databricks. This is controlled by a new `include_query_usage_statistics` flag, which defaults to `true` but, like `include_column_usage_stats`, only takes effect when `include_usage_statistics` is enabled (off by default) and requires `lineage_generate_queries` (default `true`). **If you already run Redshift usage ingestion** (`include_usage_statistics: true`), query popularity stats will start being emitted after upgrade with no config change; set `include_query_usage_statistics: false` to opt out. Enabling query usage causes read queries to be parsed by the SQL lineage aggregator, which is heavier than the default `stl_scan` table-usage path.

- #18285 **(GMS / UI)** Multi-language support (`I18N_ENABLED`) now defaults to **on** in OSS (previously off). Combined with the UI defaulting to the user's browser locale, users whose browser is set to a non-English language will now see DataHub in that language by default where a translation exists. Several languages are still Beta and may contain untranslated strings. Users can always pick their language under **Settings → Preferences**. **Action:** to restore English-only behavior, set `I18N_ENABLED=false` on GMS.

- #18130 **(Ingestion / SQL parsing)** Fixed per-query popularity statistics (`queryUsageStatistics`) being dropped or misattributed for queries that load data through temporary/staging tables — the common ELT/dbt pattern — affecting every connector that uses the shared SQL parsing aggregator (Snowflake, BigQuery, Redshift, Databricks Unity Catalog). Such a query is represented by a single merged ("composite") Query entity that lineage points to. Previously its usage stats either went missing entirely (when the temporary tables were excluded by table filters) or were emitted on separate per-statement Query entities that lineage never referenced. Usage now lands on the composite Query, the redundant per-statement Query entities are no longer emitted, and operations (`operationType`) on these tables reference the same composite Query as lineage. **No action required** — query popularity for temp-table-fed tables becomes correct after upgrade; if you previously saw usage on stray Query entities, it now consolidates onto the Query that lineage actually links to.

- **(GMS / search indexing)** Inline Elasticsearch indexing and entity-graph cache invalidation on ingest now require explicit `systemMetadata.properties.appSource = ui` (or the sync-index header), not merely a GraphQL request context. `GroupService` and `RoleService` stamp UI source via `AspectUtils.buildSynchronousMetadataChangeProposal`; other GraphQL resolvers that bypass `MutationUtils` revert to async MAE indexing. See [GMS Entity Graph Cache — Invalidation (sync writes)](../deploy/gms-entity-graph-cache.md#invalidation-sync-writes).

- **(GMS / primary storage read pool)** Optional second connection pool (Ebean) or Cassandra session for entity-aspect **reads**, while writes and `FOR UPDATE` reads stay on PRIMARY. Enable with `EBEAN_READ_POOL_ENABLED` / `CASSANDRA_READ_POOL_ENABLED` (default off). Use split-pool (same URL/hosts) to isolate connection limits, or set `EBEAN_READ_POOL_URL` / `CASSANDRA_READ_POOL_HOSTS` to offload to a replica. Separate from `DATAHUB_READ_ONLY=true`, which disables writes and does not register the read pool. See [Primary storage read pool](../deploy/primary-storage-read-pool.md).

- #18393 / #18421: **(Operations / logging)** Core services and the frontend can optionally ship logs to a Loki-compatible aggregator. Set `LOG_AGGREGATOR_ENDPOINT` to enable shipping (also used for support-bundle log collection without relying on the Kubernetes API). Opt-in; unset leaves local logging unchanged.

- **(GMS / Groups)** Fixed native group membership becoming permanently unrecoverable after a group was deleted and recreated under the same identifier. Deleting a group removed its membership edges from the graph but left each member's `nativeGroupMembership` aspect still referencing it; re-adding those members then wrote unchanged aspect content, which is suppressed both at change-log emission and by graph diff mode, so the membership never took effect — `addGroupMembers` reported success while the group stayed empty. Group deletion now clears the member-side references it is responsible for, and re-adding a member repairs a membership whose graph edge is missing. Because policies evaluate membership from the aspect while the UI and notifications read the graph, affected users could retain a deleted group's privileges while appearing to belong to no group. **Action:** none for new deletions. Members stranded by an earlier delete are repaired by re-adding them to the group; a `restore-indices` run over `corpuser` / `nativeGroupMembership` also rebuilds the missing edges, but it rebuilds references to groups that no longer exist too, so clear those aspect entries first where the group was intentionally deleted.

- **(GMS / Groups)** Adding members to a group is now all-or-nothing with respect to unknown users. Previously members were processed one at a time, so a request naming a user that does not exist added the users listed before it and then failed, leaving a partial application. The request now fails without adding anyone, and names the users it could not find. **Action:** none, unless you relied on the partial-application behavior — split such requests per user to get the old semantics.

- **(GMS / Groups)** Adding members to a group is now written in a single batched request rather than one write per member, so a large `addGroupMembers` call is substantially faster. The writes stay synchronous, so the member list is readable immediately afterwards. Note that a very large request is still partitioned by the entity client's configured batch size, so a failure part-way through can leave earlier members added — the all-or-nothing guarantee above covers unknown users, which are rejected before anything is written. **Action:** none.

### Environment Variables

- `OPTIMISTIC_LOCKING_ENABLED` (default `false`) — Use CAS aspect writes instead of `SELECT FOR UPDATE` with Ebean storage. See Other Notable Changes above and [Environment Variables](../deploy/environment-vars.md).
- `SCOPED_RETRY_ENABLED` (default `false`) — Requires optimistic locking. Retry only the conflicted URN's branch on conflict instead of the whole batch.
- `ENTITY_WRITE_LOCK_BACKEND` (default `none`) — `none` | `hazelcast`: per-`(urn, aspect)` write gate that serializes concurrent writers of the same aspect off the DB connection pool (the actual CAS conflict unit — cross-aspect writers on the same URN don't serialize; whole-entity ops like hard-delete lock the entity's full aspect set). Requires optimistic locking; independent of scoped retry.
- `ENTITY_WRITE_LOCK_ACQUIRE_TIMEOUT_SECONDS` (default `10`) — Bounds the write-lock acquire wait before proceeding lockless (CAS still guards).
- `ENTITY_WRITE_LOCK_LEASE_SECONDS` (default `300`) — Maximum gate hold: auto-releases a write lock after this long so a dead/hung holder can't wedge a URN. It also fires for a _healthy_ holder whose gated write runs longer than the lease — after which the gate no longer serializes that URN (CAS still guards). Set it above your longest expected gated write.

- `VIEW_UNRESTRICTED_ENTITY_TYPES` / `_ADD` / `_REMOVE` — Replaces `VIEW_RESTRICTED_ENTITY_TYPES`. Overlays on the `entity-registry.yml` `viewUnrestricted` baseline when `VIEW_AUTHORIZATION_ENABLED=true` (shared GMS config for Cloud Search Access Controls and OSS entity-page VBAC). Query-time search filtering remains DataHub Cloud–only. See Breaking Changes above and [Environment Variables](../deploy/environment-vars.md).

- `SEARCH_DEFAULT_ENTITY_TYPES` / `SEARCH_AUTOCOMPLETE_ENTITY_TYPES` / `SEARCH_BROWSE_ENTITY_TYPES` / `SEARCH_PRIORITIZED_*_ENTITY_TYPES` (each with optional `_ADD` / `_REMOVE`) — Configure GraphQL default entity-type lists when callers omit `types`. Unset keeps `application.yaml` defaults. An explicitly empty value searches no entity types. See [Environment Variables](../deploy/environment-vars.md).

- `EBEAN_READ_POOL_ENABLED` / `EBEAN_READ_POOL_URL` / `CASSANDRA_READ_POOL_ENABLED` / `CASSANDRA_READ_POOL_HOSTS` — Optional primary-storage read pool for entity-aspect reads. See Notable Changes above and [Primary storage read pool](../deploy/primary-storage-read-pool.md).

- `LOG_AGGREGATOR_ENDPOINT` — Opt-in endpoint for shipping service logs to a Loki-compatible aggregator (also enables support-bundle log collection). See Notable Changes above.

- #18334 **(GMS / patch)** Fixed keyed-array patch rebase (`ArrayMergingTemplate`) dropping the map key when a patch creates a new element through a deeper path — e.g. adding a field-level tag or term to a schema field with no existing `editableSchemaMetadata` entry produced an `EditableSchemaFieldInfo` with no `fieldPath` and was rejected with `HTTP 422 - fieldPath is required`. The fix applies to every keyed array (tags, terms, ownership, upstreams, etc.). This previously required an SDK-side workaround, now removed: **the Python SDK's `Dataset.patch_builder().add_tag()/add_term()` on a new schema field, and any client that patches a keyed array through a deep path, now depend on this GMS fix.** A new SDK against an older GMS (DataHub Core < 1.8.0 / DataHub Cloud < 2.1.0) regresses to the `422` on those field-level adds. **Action:** upgrade GMS to a version containing this fix before upgrading clients that rely on it.

- #18220 **(Ingestion / Unity Catalog)** ML model ingestion controls were fixed. Two things changed:

  - There is now an `include_ml_models` flag (default `true`). Set it to `false` to skip ML model ingestion entirely — no calls are made to the Databricks registered-models API. Previously there was no way to turn ML models off short of catalog/schema deny patterns.
  - `ml_model_max_results` is now enforced as a real per-schema cap on the number of ML models ingested, matching its description. `0` now ingests none. Previously the value was passed through to the API only as a page-size hint and did not bound the total, so it silently returned every model (and `0` did not disable anything). **If you have more than `ml_model_max_results` (default 1000) ML models in a single schema and were relying on all of them being ingested, raise the limit** or set `include_ml_models: false` to opt out.

  Separately, `MLModel` entities were being emitted with a hardcoded `PROD` environment regardless of the recipe's `env`, while their `MLModelGroup` used the configured `env`. `MLModel` URNs now honor `env`, so groups and models land in the same environment. Models ingested before the fix keep their old `PROD` URNs until re-ingested.

- #17894 **(GMS / metadata service)** Raised Jackson's JSON property-name length limit (`maxNameLength`) on the metadata deserialization paths. Previously only the string-value length limit was raised, leaving `maxNameLength` at Jackson's default of 50,000 characters. Deeply-nested struct field paths (e.g. dbt column-level lineage) can be carried as JSON property names in `upstreamLineage` patches and exceed that, causing GMS to reject the change with `StreamConstraintsException: Name length (N) exceeds the maximum allowed (50000)` when applying the patch. The limit now defaults to 16 MB (matching the existing value-length limit) and is tunable via the new `INGESTION_MAX_SERIALIZED_NAME_LENGTH` environment variable. GMS additionally logs a `WARN` identifying the entity/aspect when a patch carries an over-long property name or string value (the exception itself omits the offending content); these advisory thresholds are tunable via `INGESTION_OVERSIZED_NAME_WARN_THRESHOLD` (default 50,000) and `INGESTION_OVERSIZED_VALUE_WARN_THRESHOLD` (default 10,000,000). Note the string-**value** limit is unchanged (still 16 MB) — only the name limit was raised.

- #17376: **(Ingestion / Hex)** Major in-place upgrade of the `hex` connector: upstream lineage (table-level and column-level), Project → Component links, run history (`lastRefreshed`), and optional AI context documents are now extracted directly from Hex REST APIs — no external CLI, warehouse-side ingestion dependency, or query-tag scraping required. See the [Hex connector docs](https://docs.datahub.com/docs/generated/ingestion/sources/hex) for the new `include_lineage`, `use_queried_tables_lineage`, `connection_platform_map`, and `include_context_documents` options.

- **(Ingestion / dbt)** dbt test assertion entities now emit an `ownership` aspect when the dbt test node has explicit owner metadata (`meta.owner` / `config.meta.owner`).

- #17646 **(Ingestion / Dremio)** Query lineage and view-parent lineage emission now respect `schema_pattern` and `dataset_pattern` (and skip the `_accelerator_` reflection schema), matching the behavior of Snowflake and Redshift. Previously these filters only applied to the catalog walk: URNs discovered through `sys.jobs_recent` or view-parent references were emitted unconditionally, so DataHub materialized ghost dataset entities for filtered schemas with no parent container or browse path. A new report counter `lineage_dropped_filtered` records how many lineage references were skipped. **If you relied on lineage edges to filtered upstreams** (e.g. to keep references to system schemas that you excluded from the main catalog), widen `schema_pattern` / `dataset_pattern` to admit them — or run with the defaults, which allow everything.
- #17648 **(Ingestion / Dremio)** Added DataHub platform mappings for several Dremio source types that previously fell through to a lowercased default: `BIGQUERY → bigquery`, `RESTCATALOG → iceberg` (Apache Polaris OSS, Nessie with Iceberg REST, AWS Glue Iceberg REST, S3 Tables, Confluent Tableflow, Microsoft OneLake), `SAPHANA → hana`, `SNOWFLAKEOPENCATALOG → iceberg` (Snowflake's hosted Polaris), and `UNITY → databricks` (Databricks Unity Catalog). Existing Dremio recipes that previously produced lineage URNs like `urn:li:dataPlatform:restcatalog` will now produce `urn:li:dataPlatform:iceberg` (etc.); update any URN-based lineage / dashboards that depend on the old values.

- #17649 **(Ingestion / Dremio)** The `domain` recipe field now actually emits a `Domains` aspect for every Dremio container and dataset. Previously, the config field was documented and plumbed through to the aspect builder, but the aspect was never yielded, so the setting silently did nothing. Recipes that already set `domain` will now start attaching the configured domain to ingested entities — verify the domain URN/name is what you intend before upgrading. Bare names (e.g. `domain: marketing`) are now resolved against the live DataHub graph via `DomainRegistry` (same pattern as Snowflake/BigQuery), so the recipe must have a `datahub_api`/sink with a graph configured; otherwise pass a full `urn:li:domain:<id>`.
- #17651 **(Ingestion / Dremio)** Dataset properties no longer emit a synthetic `created` timestamp when Dremio does not report one. Previously, missing creation timestamps surfaced as epoch 0 (1970-01-01) on the dataset properties aspect; the field is now omitted entirely. Dashboards or alerting that treated epoch 0 as a valid `created` time should treat it as missing instead.
- #17812 **(Ingestion / Glue)** When `extract_lakeformation_tags` is enabled, the Glue connector now also extracts **column-level** Lake Formation tags by default (new `extract_lakeformation_column_tags`, default `true`) and can propagate a database's Lake Formation tags down to its tables and columns (new `propagate_lakeformation_tags`, default `false`). Existing recipes with `extract_lakeformation_tags: true` will start emitting directly-assigned column tags after upgrade with no config change; set `extract_lakeformation_column_tags: false` to retain the previous (table/database-only) behavior. Inherited (propagated) tags are marked with propagation attribution and a `propagated` context so they can be distinguished from directly-assigned tags. No additional AWS API calls are made — all tag levels come from the existing per-table `GetResourceLFTags` response.

- #17860 **(CLI / Python SDK)** Mutual TLS (mTLS) client authentication is now supported for every outbound HTTPS path in the CLI / SDK and any caller that builds a session via `RequestsSessionConfig`. Set `DATAHUB_CLIENT_CERT_PATH` (and optionally `DATAHUB_CLIENT_KEY_PATH` for the kubernetes `tls`-secret layout where cert and key live in separate files) in the process environment and the SDK presents the client certificate during the TLS handshake. No client certificate is sent when neither is configured — fully backwards compatible.

- #17927 **(Ingestion / Matillion)** Several improvements to the `matillion-dpc` connector:
  - **Folder hierarchy in containers:** pipelines and components are now organized into a browsable container tree that mirrors their path in Matillion (`Project › Environment › <folder> … › Pipeline › Component`), instead of all pipelines sitting flat under the environment. Folder levels are derived from the pipeline path, so the browse tree lines up with the paths used in `pipeline_patterns`. Components (DataJobs) now also carry a `container` aspect and browse directly under their pipeline. Browse paths no longer include the entity itself as a trailing node.
  - **Environment-scoped lineage:** lineage jobs whose environment cannot be resolved (not published and not seen in execution history) are now skipped rather than emitted as flows floating under the bare project. Enabling `extract_run_history` (or `include_unpublished_pipelines`) helps resolve environments for unpublished child orchestrations. A `lineage_jobs_skipped_no_environment` report counter records skips.
  - **Run history at both levels:** per-execution `DataProcessInstance` entities are now emitted for the pipeline (DataFlow) as well as each component (DataJob), populating the "Runs" tab at both levels.
  - **New `extract_run_history` flag** (default `false`): emit run history for published pipelines without also discovering unpublished ones (implied when `include_unpublished_pipelines` is enabled).
  - **Fixed external links:** pipeline and run links now point at the Data Productivity Cloud (Maia) console (`app.matillion.com`) with a valid query, instead of an invalid `timeFrame` filter. Pipeline links search the pipeline file name only (the console search does not match the full folder path). Streaming pipelines, which have no dedicated console deep-link, no longer emit a link built from the API host that did not resolve.
  - **New `include_dependent_pipelines` flag** (default `true`, preserves prior behavior): when disabled, child pipelines that appear only in lineage events (and were not discovered as project pipelines) are no longer created as their own DataFlows/DataJobs; lineage for discovered pipelines is unaffected.
  - **`include_external_urls` now defaults to `false`:** Matillion console links (project, run, and pipeline) are no longer emitted unless you opt in with `include_external_urls: true`. On re-ingest, console links emitted by earlier versions are removed. The default was flipped because the pipeline link searches the observability dashboard by file name and only resolves for pipelines that ran recently and whose editor name matches their file name.
  - **Environment and folder containers are always emitted:** `extract_projects_to_containers` now only controls whether the environment and folder containers nest under a top-level project container. Setting it to `false` no longer suppresses those containers — they hang at the root instead.
  - **Multi-environment lineage:** a pipeline path that is published or executed under more than one environment now has its lineage flow and component nested under each of those environments, rather than being attributed to whichever environment was discovered last.
  - **Note on toggling `include_unpublished_pipelines`:** published-only ingestion keys DataFlows on the full pipeline path, while unpublished discovery keys on the base pipeline name, so flipping this flag can change a pipeline's DataFlow/DataProcessInstance URNs and orphan entities emitted under the previous setting. Pick a value per source and keep it stable.
- #17891 **(Ingestion / Teradata)** Teradata profiling now respects `profile_table_size_limit` (default **5 GB**); tables larger than the limit are skipped by default, bringing Teradata in line with Snowflake, BigQuery, Databricks, and Oracle. Table size is derived from DBC space accounting (`SUM(CurrentPerm)` in `DBC.TableSizeV`). Tables whose size cannot be determined (e.g. the ingestion user lacks `SELECT` on `DBC.TableSizeV`) are still profiled (fail-open). **Action:** to restore the previous behavior of profiling all tables regardless of size, set `profile_table_size_limit: null` under `profiling`.
- **(Ingestion / Databricks Unity Catalog)** When `usage_data_source` is set to `SYSTEM_TABLES` (or `AUTO` with a SQL warehouse configured), the connector now reads query history from `system.query.history` and derives usage statistics, operational stats, and query entities by parsing those statements through the shared SQL parsing aggregator (the same component used by the Snowflake, BigQuery, and Redshift connectors), which deduplicates identical statements by fingerprint so each distinct query is parsed only once. Table and column lineage continue to be sourced natively from `system.access.table_lineage` and `system.access.column_lineage` and are unaffected. Query entities are now emitted for warehouse statements on this path (`include_queries`, default `true`; `include_query_usage_statistics`, default `true`). The usage and lineage history window on the system-tables path may extend up to 365 days (the previous cap was 30 days, which applied only to the REST API path). Existing Databricks Unity Catalog ingestions that set a `warehouse_id` or use `usage_data_source: SYSTEM_TABLES` are affected; no recipe changes are required unless you want to opt out (`usage_data_source: API`). **Known limitation:** Databricks query history does not record the catalog or schema that was active when each query ran. As a result, queries that reference tables by a short (one-part) name only — typical of ad-hoc notebook queries — cannot be attributed to a specific table, and usage or operation counts for those queries may be lower than in previous releases.

- #17971 **(Ingestion / Databricks Unity Catalog)** On the system-tables usage path, a time window that returns **no** queries (an idle workspace) now emits zero-value `datasetUsageStatistics` for the ingested tables, where it previously emitted none. This aligns Unity with the Snowflake, BigQuery, and Redshift connectors, which stamp a zero datapoint whenever the usage read succeeds. Because `datasetUsageStatistics` is a timeseries aspect written via UPSERT, this records a current-bucket zero datapoint and does **not** delete prior usage history. A genuine fetch or permission failure still emits nothing (it is surfaced as a run failure instead), so existing usage history is never overwritten with zeros on error.

- #18017 **(Ingestion / Power BI)** Hive ODBC sources are now resolved to the `hive` data platform instead of `hadoop`. Previously both folded into a shared `(hadoop|hive)` mapping, which emitted upstream URNs under `urn:li:dataPlatform:hadoop` (never matching the Hive connector's `hive` URNs) and broke native SQL parsing because sqlglot has no `hadoop` dialect, so Hive lineage was silently dropped. After upgrade, new runs emit `hive` upstreams that parse correctly and align with the Hive connector; any previously-emitted `hadoop` upstreams were already broken/dangling and are retired by stateful stale-entity removal (if enabled) or can be cleaned up manually. Hadoop (non-Hive) resolution is unchanged and no recipe changes are required.
- #18289 **(Ingestion / S3, GCS, ABS)** `max_rows` (default **100**) now also bounds schema inference for `.json` files, where it was previously ignored. A `.json` file holding a single object is no longer read end to end: it is streamed and every array inside it is truncated to `max_rows` elements. This removes an out-of-memory risk on large files such as `{"data": [ ...millions... ]}`, but the inferred schema is now a sample — for `{"rows": [ ...5000 records... ]}`, a field that first appears in record 3000 is no longer reported, and nullability is decided from the first `max_rows` records instead of all of them. Top-level JSON arrays and `.jsonl` files were already sampled this way, so only single-object `.json` files change. **Action:** if you need the previous exhaustive behavior for `.json` files, raise `max_rows` above the largest array you care about (note this raises memory use for CSV/TSV inference too).

- **(Spark lineage)** The `acryl-spark-lineage` agent now shades its bundled OpenLineage under `io.acryl.shaded.io.openlineage` instead of exposing it at `io.openlineage`. This lets the agent run alongside environments that ship their own OpenLineage on the Spark classpath — notably **Amazon EMR 7.12+ / SageMaker Unified Studio (DataZone)**, whose built-in `/usr/share/aws/datazone-openlineage-spark/lib/` jars previously collided with the agent's copy and failed the Spark job. The destructive workaround (`rm -rf /usr/share/aws/datazone-openlineage-spark/lib/`) is no longer needed; both DataHub and DataZone lineage can be captured on the same cluster. The user-facing listener (`datahub.spark.DatahubSparkListener`) and all `spark.datahub.*` / `spark.openlineage.*` config are unchanged — no recipe changes required. The OpenLineage extension SPI (`io.openlineage.spark.extension.*`), which data-source connectors implement at its canonical name, is intentionally left unrelocated. **Action:** only required if you depended on the agent transitively exposing `io.openlineage.*` classes to your own code (rare) — reference the shaded coordinates instead.

## v1.6.0.3

Patch release for v1.6.0: authorization tightening, SecretService caller guard, Python **3.11+** on this line, and CVE dependency bumps. Changelog: [v1.6.0.2...v1.6.0.3](https://github.com/datahub-project/datahub/compare/v1.6.0.2...v1.6.0.3).

Requirements:

- CLI / Python SDK: **1.7.0.13** (default; security patches). Older 1.6.0.x / 1.7.0.x CLIs still work.
- Helm Chart: 1.1.2

From v1.6.0 / v1.6.0.1 / v1.6.0.2: drop-in image bump. Upgrade the CLI to 1.7.0.13 for the security patches; older CLIs remain compatible. No ZDU or Helm chart change.

### Breaking Changes

- **(CLI / Python, v1.6.0.x packages only)** The v1.6.0.x CLI/SDK line requires **Python 3.11+** (`master` / 1.7.0.x still supports 3.10). If you stay on 1.6.0.3 packages, rebuild venvs. Notable floors on that line: `urllib3` 2.x, `confluent-kafka` ≥2.15.1, `snowflake-connector-python` ≥4.7.3, patched `unstructured` extras. Airflow 2.x urllib3 1.26 constraint files are unsatisfiable.

- **(GMS / Secrets)** `SECRET_SERVICE_CALLER_GUARD_MODE` defaults to **`ENFORCE`**. Browser sessions and user PATs can no longer decrypt UI secrets via `getSecretValues`. Use [datahub-actions](../actions/actions/executor.md) with system client credentials, or `AUDIT` during rollout. Custom plugins must call `SecretService.encrypt/decrypt(OperationContext, ...)`.

- **(GMS / Authorization)** Stricter checks across GraphQL, OpenAPI, and Rest.li: `patchEntity` authorizes by URN type; asset-settings writes need **Edit Entity** or **Manage Asset Summary**; form assign/unassign needs **Manage Compliance Forms**; analytics `_search` needs **Analytics API access**; `corpUserCredentials` reads need **Manage User Credentials**.

### Other Notable Changes

- Default bundled CLI / Python SDK is **1.7.0.13** for security patches; older CLIs still work.
- Opt-in Play security headers (`DATAHUB_SECURITY_HEADERS_*`). `getSecretValues` isolates per-secret decrypt failures.
- Additive document `semanticText` embedding-source aspect.
- Java and Python CVE bumps (Spring 7.0/4.0 patches, Jackson 2.22.2 / Parquet 1.18.1, mariadb-java-client 2.7.14, aiohttp 3.14.3, and related lockfile pins). Rebuild/redeploy picks them up.

## v1.6.0.2

Patch release for v1.6.0 — security and authorization hardening plus CVE dependency bumps. No new features; no schema or model changes.

Requirements:

- CLI / Python SDK: 1.6.0.17, 1.7.0.3
- Helm Chart: 1.1.2

### Breaking Changes

- #18886 **(GMS / Auth)** The hardcoded `systemClientSecret` default (`JohnSnowKnowsNothing`) has been removed from the server configs. **Action:** set `DATAHUB_SYSTEM_CLIENT_SECRET` on GMS, MAE/MCE/PE consumers, the frontend, and Actions before upgrading — services relying on the built-in default will fail to authenticate.

- #19508 **(GMS / Timeseries read authorization)** Dataset profile, usage, and operations timeseries (and dashboard usage statistics) now require the matching **View Dataset Profile / Usage / Operations** privileges on Rest.li and OpenAPI as well as GraphQL. Dedicated timeseries APIs (`getTimeseriesAspectValues`, OpenAPI timeseries scroll, `getTimeseriesStats` with a URN filter) also require **Get Timeseries Aspect API** when REST API authorization is enabled. **Action:** grant those privileges (or rely on the default `view-dataset-sensitive` policy) to API clients that previously read these aspects with only entity GET. Chart usage statistics are unchanged.

- #19360 **(GMS / Role and group membership writes)** Writes to aspects that grant privileges are now authorized at the aspect layer across GraphQL, OpenAPI, and Rest.li. Adding a role (`roleMembership`) requires **Manage Policies**; adding a user to a group (`groupMembership` / `nativeGroupMembership`) requires **Edit Group Members**; adding a corpGroup owner (`ownership`) requires **Edit Owners** — or **Manage Users & Groups** when the actor is adding themselves. Only additions are checked; removals, unchanged re-ingestion, and system writes pass. Previously **Edit Entity** on a user was enough to grant that user the Admin role. **Action:** grant **Manage Policies** to automation that writes `roleMembership` outside the UI; membership-only sync (LDAP, Okta, Azure AD, `datahub user upsert`) needs **Edit Group Members** or **Manage Users & Groups**. Toggle via `metadataChangeProposal.validation.aspectAuthorization.privilegeGrant.enabled` (default `true`).

- #18740 **(GMS / Documents)** Document authorization is now enforced across GraphQL, OpenAPI, and Rest.li: CREATE accepts `CREATE_ENTITY` / `EDIT_ENTITY` / `MANAGE_DOCUMENTS`, UPDATE accepts `EDIT_ENTITY` / `MANAGE_DOCUMENTS`, DELETE accepts `DELETE_ENTITY` / `MANAGE_DOCUMENTS`. `document` is also added to `VIEW_RESTRICTED_ENTITY_TYPES`, so with `VIEW_AUTHORIZATION_ENABLED=true` documents are gated like other catalog entities. **Action:** grant the document privileges (or `MANAGE_DOCUMENTS`) as needed and ensure readers have View Entity / Get Entity.

### Known Issues

### Potential Downtime

### Other Notable Changes

**Security fixes:**

- #19297 **(Auth)** The built-in self policy granted to every actor on their own entity was flattening the full ENTITY READ privilege map, which also handed out edit privileges on your own corpuser entity. It is now limited to `VIEW_ENTITY_PAGE` and `GET_ENTITY`.
- #19316 **(Auth)** `POST /auth/signUp`, `/auth/resetNativeUserCredentials`, `/auth/verifyNativeUserCredentials`, and `/auth/getSsoSettings` now require GMS **system client** credentials, matching `/auth/generateSessionTokenForUser`. A user session token calling these GMS helpers directly gets **401**; frontend login, signup, password reset, and SSO are unaffected.
- #19384 **(Auth)** Aspect authorization no longer trusts client-supplied `appSource` system metadata to identify system writes.
- #19405 **(Auth)** Incidents raised on a schema field are now authorized against the parent entity.
- #19298, #19299, #19300 **(UI)** Stored XSS fixes: query and incident descriptions are sanitized (the legacy `MarkdownViewer` is removed), the documentation editor's PDF preview iframe `src` is sanitized, and dangerous `renderUrl` schemes on embeds are rejected.

**Dependency CVE bumps:**

- Logback 1.5.38 (CVE-2026-9828, CVE-2026-10532), Log4j 2.25.5 (CVE-2026-49844), Netty 4.2.17.Final (CVE-2026-59902), libthrift 0.23.0 (CVE-2026-43869), Jetty 12.1.10 (CVE-2026-10050), httpcore5 5.4.3 (CVE-2026-54399), micrometer-core 1.16.6 (CVE-2026-40983, CVE-2026-40984), reactor-netty-core 1.3.6, netty-reactive-streams 3.0.9.
- Apache Parquet 1.18.0, which refreshes its shaded Jackson to jackson-databind 2.22.1 (CVE-2026-54512, CVE-2026-54513).
- Python ingestion: nltk 3.10.3 (CVE-2026-12075).

## v1.6.0.1

Patch release for v1.6.0 — security patches, bug fixes, and stability improvements. No new features; no schema or model changes.

Requirements:

- CLI / Python SDK: 1.6.0.17, 1.7.0.3
- Helm Chart: 1.1.2

### Breaking Changes

- #17904 **(Auth / Logical Parent)** Linking a physical dataset to a logical parent now requires **Edit Entity** on both the **child dataset** and the **proposed parent** dataset. Clearing a logical parent requires Edit Entity on the child only. This runs as an `AspectPayloadValidator` across all APIs (GraphQL, OpenAPI, RestLI, ingestion MCPs). System-sourced writes are exempt. **Action:** Grant Edit Entity on logical-parent datasets to principals that create or change logical-parent links, or disable via `metadataChangeProposal.validation.aspectAuthorization.logicalParent.enabled=false` in Spring config.

- #17904 **(Auth / Data Products)** Modifying `dataProductProperties.assets` (adding or removing members from a data product) now requires authorization. The actor must satisfy **either**: `MANAGE_DATA_PRODUCTS` on at least one domain associated with the data product, **or** `EDIT_ENTITY_DATA_PRODUCTS` on every changed asset entity. `EDIT_ENTITY` satisfies both paths. This applies to UPSERT and PATCH operations. **Action:** Ensure service accounts have the required privileges, or disable via `metadataChangeProposal.validation.aspectAuthorization.dataProductMembership.enabled=false` in Spring config.

- #17904 **(Auth / Query entities)** When view authorization is enabled (`VIEW_AUTHORIZATION_ENABLED=true`, default `false`), reading a Query entity now requires `VIEW_ENTITY_PAGE` or `EDIT_QUERIES` (or `EDIT_ENTITY`) on **every subject dataset** of that query. Queries with no subjects are denied. **Action:** Only affects deployments with `VIEW_AUTHORIZATION_ENABLED=true`. Grant view or edit-queries privileges on subject datasets as needed.

- #18533 **(GMS / Structured Properties)** Creating a structured property is now rejected when its `qualifiedName` would collide with another property's Elasticsearch field name after `.` → `_` normalization (e.g. `certification.status` vs `certification_status`). Additionally, string-backed structured property values (`string`, `rich_text`, `date`, `urn`) are now rejected when their UTF-8 encoding exceeds the keyword max length (default **32,766 bytes**, configurable via `STRUCTURED_PROPERTIES_KEYWORD_MAX_LENGTH`). Previously oversized values were accepted by the primary store and failed silently at ES indexing time. **Action:** Choose `qualifiedName` values that remain distinct after `.` → `_` normalization. Shorten text property values under the limit, or store large content as asset documentation.

- #18579 **(GMS / PATCH validation)** Six aspect validators now run on `PATCH` operations in addition to `CREATE`/`UPSERT`: `StructuredPropertiesValidator`, `FieldPathValidator`, `FormPromptValidator`, `LifecycleStageValidator`, `PolicyFieldTypeValidator`, and `LogicalParentFieldPathValidator`. PATCH validation only checks `add`/`replace` values — `remove` operations and already-stored values are not re-validated. There is no env var to disable PATCH validation specifically; individual validators can be disabled entirely via their `@ConditionalOnProperty` where available, but `StructuredPropertiesValidator`, `FieldPathValidator`, `FormPromptValidator`, `LifecycleStageValidator`, and `PolicyFieldTypeValidator` have no config toggle. **Action:** None for valid data; a PATCH that now fails was writing a value an equivalent upsert would already have rejected.

- #18798 **(GMS / Ebean transaction retries)** When a metadata write exhausts retries on a retryable database transaction conflict (SQLState `40001` / `40P01`, or MySQL vendor code `1213`), GMS now surfaces a structured conflict error instead of a generic 500. OpenAPI and Rest.li return **HTTP 503** with body `{"error": "...", "code": "DATABASE_TRANSACTION_CONFLICT", "retryable": true}` and a `Retry-After` header (default `1` second). GraphQL returns error extensions `{"code": 503, "type": "SERVICE_UNAVAILABLE"}` (no `Retry-After` in GraphQL; HTTP status remains 200 per GraphQL convention). Non-deadlock retry exhaustion is unchanged (generic 500). PostgreSQL writes also acquire row locks in consistent primary-key order to prevent lock-order deadlocks. **Action:** Clients that previously retried or alerted on 500 for write failures should treat `DATABASE_TRANSACTION_CONFLICT` / GraphQL `SERVICE_UNAVAILABLE` as retryable. Configuration: `EBEAN_MAX_TRANSACTION_RETRY` (default `null` → 3 retries / 4 total attempts), `EBEAN_RETRY_INITIAL_BACKOFF_MS` (default `50`), `EBEAN_RETRY_MAX_BACKOFF_MS` (default `1000`), `EBEAN_RETRY_AFTER_SECONDS` (default `1`), `EBEAN_RETRY_BACKOFF_SQL_STATES` (default `40001,40P01`), `EBEAN_RETRY_BACKOFF_VENDOR_CODES` (default `1213`). Opt-in `EBEAN_ENTITY_WRITE_ADVISORY_LOCK_ENABLED` (default `false`, PostgreSQL only) serializes concurrent writers to the same entity via `pg_advisory_xact_lock`.

- #18115 **(System-update)** `RestoreColumnLineageIndices` and `RestoreDbtSiblingsIndices` bootstrap steps are now **disabled by default** (previously always-on). These index-repair steps ran on every GMS startup; they now require `RESTORE_COLUMN_LINEAGE_INDICES_ENABLED=true` or `SYSTEM_UPDATE_RESTORE_DBT_SIBLINGS_INDICES_ENABLED=true` to run. **Action:** If you relied on these steps to repair lineage or dbt sibling index data on startup, set the corresponding env var to `true`.

### Known Issues

### Potential Downtime

- **(Search / Structured Properties)** With both `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX=true` (the latter defaults to true), system-update reindexes entity search indices when an existing structured-property field's Elasticsearch type differs from the definition-driven target (e.g. `float` vs intended `double`). Expect longer system-update runtime on the first upgrade if mismatched fields exist. Set `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX=false` to skip. (#18698, #18768)

- #18531 **(GMS / MySQL collation repair)** `SqlSetup` now automatically detects and repairs non-binary collation on `metadata_aspect_v2` `urn` and `aspect` columns. If your MySQL table uses a case-insensitive collation (e.g. `utf8mb4_general_ci`, `utf8mb4_0900_ai_ci`), startup runs `ALTER TABLE metadata_aspect_v2 CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin`, which **rebuilds and locks the entire table**. On large tables (millions of rows) this can take minutes to hours. There is no env var to skip this check. PostgreSQL is unaffected. **Action:** Before upgrading, check collation with `SELECT COLUMN_NAME, COLLATION_NAME FROM information_schema.columns WHERE table_name='metadata_aspect_v2' AND column_name IN ('urn','aspect')`. If already `utf8mb4_bin`, no action needed. If not, schedule the upgrade during a maintenance window.

### Other Notable Changes

**Security fixes:**

- #18140 **(Auth)** `DataHubOAuthAuthenticator` no longer logs bearer tokens at DEBUG level. Tokens are now redacted in all log output.
- #17252 **(Security)** Profile image URLs (`pictureLink`) are now validated server-side. Only HTTPS URLs pointing to public hosts are accepted; `javascript:`, `data:`, `file:`, and private-network URLs are rejected. Configure via `MCP_VALIDATION_URL_ENABLED` (default `true`), `MCP_VALIDATION_URL_ALLOW_HTTP` (default `false`), and `MCP_VALIDATION_URL_EXTRA_DENY_HOSTS`.
- #18023 **(GraphQL)** Typed `LoadableType` resolvers now reject Restricted placeholder entities, preventing authorization bypass on restricted content.
- **(Deps)** wire-runtime 5.2.0 → 6.3.0 (CVE-2026-45799), cryptography >= 49.0.0 (CVE-2026-69249), lz4-java → 1.11.1 (CVE-2025-12183), jackson-databind → 2.21.5 (CVE-2026-54512/54513), PostgreSQL JDBC → 42.7.12 (CVE-2026-54291), Netty → 4.2.16.Final, Jetty → 12.1.10, spring-security (patch bump), commons-configuration2 (patch bump), Shiro → 2.2.1, PyJWT → 2.13.0 (GHSA-xgmm-8j9v-c9wx), redshift-connector >= 2.1.14 (CVE-2026-8838), idna >= 3.15 (CVE-2026-45409), pyasn1 and gitpython (patch bumps).

**Search & indexing:**

- #17716, #18842 **(Search)** Structured property filters now honor `valueType` and return complete result sets for URN-typed and number-typed properties.
- #18549, #18552, #18708, #18768 **(Search)** String-backed structured property keyword mappings now set a byte-safe `ignore_above` limit (default 8191 chars). Applied in-place without forcing a full reindex. Reverted on TEXT fields to avoid breaking text search. Values exceeding the limit remain in `_source` but are excluded from the keyword inverted index (not searchable/filterable) — this is graceful degradation replacing the previous behavior where oversized values caused the entire document to be dropped from the index.
- #18725 **(Search)** Invalid URN values are skipped with a warning during structured property string mapping instead of failing the entire mapping.
- #18276 **(Search)** `allowedValues` ordering on structured properties is preserved in search filter dropdowns.
- #17641, #17644 **(Search)** Fixed ES8 spurious reindex loops caused by mapping normalization differences, and legacy range queries in aggregations that failed under ES8's stricter parser.
- #17668 **(Search)** Search no longer truncates result pages when individual hits contain unparseable URNs.

**GMS & backend:**

- #18334, #18346 **(Patch)** Fixed `ArrayMergingTemplate` dropping the map key when a patch creates a new element through a deeper path — e.g. adding a field-level tag to a schema field with no existing `editableSchemaMetadata` entry produced an entry with no `fieldPath` (HTTP 422). Applies to tags, terms, ownership, and all keyed arrays.
- #18401 **(GMS)** Aspect keys are now sorted before `FOR UPDATE` to prevent lock-order deadlocks between concurrent multi-row writes and hard-deletes on MySQL.
- #17415, #17604 **(GMS)** `ownerTypes` are now materialized from the owners list on both `CREATE_ENTITY` and regular upsert writes.
- #17959 **(GMS)** Hard-deleting an entity no longer throws a `NullPointerException` when the version range for an aspect is empty.
- #17732 **(GMS)** `hasChildDomains()` now cross-checks OpenSearch results against MySQL before blocking parent deletion, preventing stale search index results from blocking valid deletes.
- #17634 **(GMS)** `getMergedEdges` now keys by the full `Edge` object instead of `hashCode`, preventing "Duplicate key" exceptions on hash collisions.
- #17449, #17905 **(Patch)** PATCH operations with JSON Pointer paths ending in `/` no longer throw `JsonException` when the targeted aspect doesn't exist.

**Auth & policies:**

- #18011 **(Auth)** REST API tag writes now accept the `EDIT_ENTITY_TAGS` privilege as intended.
- #17977 **(Auth)** Authorization checks for data product mutations now read domain info directly instead of through the entity client cache.
- #18117 **(Auth)** The policy list endpoint no longer throws on policies with unrecognized types or states.
- #18119 **(Auth)** The role policies list API now filters out non-policy entities.
- #18446 **(GraphQL)** Data products with no associated domain can now be deleted.

**Frontend:**

- #18481 **(UI)** The Data Contract tab now displays custom assertion names when set.
- #18012 **(UI)** Field-level profile data now matches correctly when BigQuery returns lowercased column paths.
- #17757 **(UI)** Fixed a regression that caused timezone data to be unavailable in date/time pickers.
- #18394 **(UI)** Documents marked as hidden no longer inflate search result counts.

**Upgrade & system-update:**

- #18598 **(Upgrade)** The reindex alias swap now retries on doc-count mismatch instead of failing immediately.
- #18308 **(Upgrade)** Consistency check IDs are now filtered per entity type before `checkBatch`.
- #18384, #18535 **(ZDU)** Zero-downtime upgrade orphan cleanup no longer deletes the semantic search index; missing-index case handled gracefully.
- #18204 **(GMS)** Dashboard usage statistics now correctly set per-user view counts.
- #18307, #18043 **(Consumer)** MCE consumer `commitAndContinue` catches `RejectedExecutionException` during shutdown; OpenTelemetry span export switched to non-blocking.

## v1.6.0

Requirements:

- CLI / Python SDK: 1.6.0
- Helm Chart: 1.0.3

**ZDU (zero-downtime upgrade):** v1.6.0 is a **must-install** release before enabling Elasticsearch/OpenSearch ZDU. Deploy this version with Helm chart **1.0.3** and let system-update complete. Enable `global.datahub.systemUpdate.zdu` later with Helm chart **1.1.0** (for example when upgrading to [v1.7.0](#v170)) for a subsequent OpenSearch/Elasticsearch version bump. This release ships the server-side ZDU infrastructure, schema version index, aspect migration sweep safeguards, and the Helm values foundation required for staged index upgrades.

### Breaking Changes

- #16816 / #17351: **(GMS / Java services)** Spring Boot upgraded from 3.5.6 to **4.0.5** (later patch to **4.0.6** for CVE fixes), including **Spring Framework 7.0** and **Spring Kafka 4.0**. Official Docker images and Helm deployments are updated together. **Action:** If you ship custom GMS plugins, Spring `@Configuration` extensions, or Kafka listener customizations against DataHub's classpath, recompile and retest against Spring Boot 4 before upgrading production.

- #16625 / #16680: **(Frontend)** The V1 UI has been **fully removed** from the codebase (not merely deprecated). `THEME_V2_ENABLED`, `THEME_V2_DEFAULT`, and related env vars are required; there is no fallback to V1. Helm users should set `datahub-gms.theme_v2.enabled` and `datahub-gms.theme_v2.default` to `true` and `datahub-gms.theme_v2.toggleable` to `false`.

- #17214: **(Frontend / Play 3 + Apache Pekko)** `datahub-frontend` is upgraded from Play 2 / Akka to **Play 3** and **Apache Pekko**. Session and flash cookies use Play 3's JWT-based signing; error responses from the frontend proxy use a custom JSON `HttpErrorHandler` instead of Play's default HTML pages. See the `DATAHUB_SECRET` requirement below.

- #16982: **(Auth)** The deprecated `corpUserInfo.active` field is **no longer considered** for session eligibility. Users gated on `active` for login must migrate to supported CorpUser status mechanisms.

- #16887: **(Operations / Elasticsearch)** Optional **Elasticsearch side zero-downtime upgrade (ZDU)** for OpenSearch/Elasticsearch version bumps. **v1.6.0 is a must-install prerequisite** — deploy it with Helm chart **1.0.3** and complete system-update before enabling ZDU on a later upgrade. When enabled via Helm (`global.datahub.systemUpdate.zdu`), system-update runs staged index upgrades with reduced downtime; scale-down during system-update is disabled automatically when ZDU is enabled. **Enable ZDU with Helm chart 1.1.0** (for example on the [v1.7.0](#v170) upgrade path). See chart values for `preEnable` / `enable` and index upgrade tuning (`global.elasticsearch.index.upgrade`, `global.elasticsearch.buildIndices`).

- #16930: **(Operations / Upgrades)** Background **aspect schema version migration sweep** runs during upgrades on large deployments. The sweep migrates stale aspect schema versions and avoids overwriting aspects that were updated concurrently during the sweep window.

- #17493: **(Operations / Retention)** Retention policies from `boot/retention.yaml` are **re-applied during system-update** when retention is configured, so policy changes shipped with an upgrade take effect without a separate manual ingest step.

- **Structured properties write validation (GMS):** Upserts, patches, and MCP writes to the `structuredProperties` aspect are now handled in GMS by `StructuredPropertiesValidator` (at `validateProposed`) and `StructuredPropertiesAssignmentMutator` (before commit), for all APIs (GraphQL, OpenAPI, ingestion). With the default `STRUCTURED_PROPERTIES_DROP_MISSING_PROPERTY_VALUES_WITH_WARNING=true`, assignments whose property definition entity is missing or has no `propertyDefinition` aspect are **removed from the proposal** (server WARN per dropped URN) instead of failing the entire write at definition lookup. If the proposal had assignments but **none** remain valid after filtering, the write is **rejected**. Clearing structured properties (empty aspect) is unchanged. **Action:** Pipelines that must fail when any orphaned assignment is present should set `STRUCTURED_PROPERTIES_DROP_MISSING_PROPERTY_VALUES_WITH_WARNING=false` on GMS and restart; otherwise expect stale property URNs to be stripped on the next write. See [Structured Properties — orphaned assignments](https://datahubproject.io/docs/api/tutorials/structured-properties#orphaned-assignments-and-write-behavior) and [`STRUCTURED_PROPERTIES_DROP_MISSING_PROPERTY_VALUES_WITH_WARNING`](https://datahubproject.io/docs/deploy/environment-vars/).

- #17465 The default ingestion profiler for SQL connectors is now `sqlalchemy` instead of `ge` (Great Expectations). The SQLAlchemy profiler provides equivalent functionality without requiring the Great Expectations library. To keep using the Great Expectations profiler, install the new optional extra and set the method explicitly in your recipe:

  ```bash
  pip install 'acryl-datahub[profiling-ge]'
  ```

  ```yaml
  source:
    config:
      profiling:
        enabled: true
        method: ge
  ```

  Note: `acryl-datahub[snowflake]` (and other SQL connector extras) no longer install `acryl-great-expectations` by default. Recipes that previously relied on the GE default profiler will now use the SQLAlchemy profiler automatically (no action needed in most cases). Recipes that explicitly set `profiling.method: ge` without installing `[profiling-ge]` will fail with a `ConfigurationError` pointing at the fix.

  **Deprecation notice:** The Great Expectations profiler is now considered legacy and is planned for removal in a future release. New deployments should rely on the default SQLAlchemy profiler. Existing users that still depend on `method: ge` should plan to migrate.

- #17563 **Unity Catalog profiling now defaults to `method: sqlalchemy`** instead of `method: ge`. This aligns Unity Catalog with all other SQL connectors after #17465 flipped the global default. If your Unity Catalog recipe enables profiling and relied on the Great Expectations profiler, add the following to your recipe and install the extra:

  ```bash
  pip install 'acryl-datahub[unity-catalog,profiling-ge]'
  ```

  ```yaml
  source:
    config:
      profiling:
        enabled: true
        method: ge
  ```

- **Search filters (REST, GraphQL, SDK):** The Pegasus `Criterion` record and GraphQL `FacetFilterInput` no longer expose a singular `value` field. Send match values only via `values` (a string array; use a one-element array where you previously passed a single string). Clients that still serialize `value` must migrate; server-side auto-conversion and related logging have been removed.

- #16842: **(Ingestion / Athena) Upstream lineage URNs changed for Glue-backed catalogs.** Athena tables backed by the AWS Glue Data Catalog (i.e. using `awsdatacatalog` or any catalog whose type resolves to `GLUE`) now emit upstream lineage to Glue dataset URNs (`urn:li:dataPlatform:glue`) instead of S3 URNs (`urn:li:dataPlatform:s3`). Iceberg tables in non-Glue catalogs (e.g. Hive Metastore, Lambda, Federated) now emit upstream lineage to Iceberg dataset URNs (`urn:li:dataPlatform:iceberg`). If your upstream Glue or Iceberg connector is configured with a non-default `platform_instance`, set the new `glue_platform_instance` / `iceberg_platform_instance` options on the Athena source so the upstream URNs match. If you have downstream dashboards, saved searches, or lineage queries that reference the old S3 upstream URNs for Athena tables, update them after re-running ingestion.
- **(Docker / Gradle)** Java service images (`datahub-gms`, `datahub-mce-consumer`, `datahub-mae-consumer`, `datahub-upgrade`, `datahub-frontend-react`) use a **default base image** and apk-style packages at build time. Override the base with Docker **`BASE_IMAGE`** / Gradle **`-PdockerBaseImage=...`**, and the apk repository line with **`APK_REPOSITORY_URL`** / **`-PapkRepositoryUrl=...`**. If you previously passed a legacy Gradle property for a custom package mirror, migrate to **`apkRepositoryUrl`** (and ensure the mirror layout matches your chosen base image). **`datahub-actions`** uses the same **`BASE_IMAGE`** build arg.
- #17407: BigQuery **`extract_policy_tags_from_catalog`:** The policy tag extraction feature has been rewritten to use `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` combined with batch Data Catalog API calls instead of per-column `get_table()` and `get_policy_tag()` calls. This eliminates millions of redundant API calls (e.g. 434k → ~10 for a 29k-table warehouse), reducing extraction time from hours to seconds. The old code path has been removed with no fallback. Action required if you use `extract_policy_tags_from_catalog: true`: (1) Verify BigQuery API v2 is available in your environment (available since ~2020). (2) If the Data Catalog API is blocked by VPC Service Controls, policy tag resource names will be stored instead of display names — this is graceful degradation, not a failure. (3) Review ingestion logs for any new warnings about missing `policy_tags` column in INFORMATION_SCHEMA results.
- **Bootstrap Steps Moved to System-Update Job.** The following metadata ingestion steps now run during system-update instead of GMS startup:

  - Entity Types ingestion

  On the first deploy after this change, these entities will be re-ingested across the cluster. Per-entity existence checks prevent duplicate data writes.

- #16473: Vertex AI Source - **ML Model version set URNs now scoped per project**: Previously, all Vertex AI model versions shared a version set based solely on the numeric model ID, which caused conflicts when multiple GCP projects contained models with the same numeric ID (GCP model IDs are project-local, not globally unique). Version sets are now scoped per project, preventing `422 ValidationException` errors during ingestion. After upgrading, existing model version entities will be orphaned in their old version sets; new ingestion runs will create correctly scoped version sets. Old orphaned entities can be cleaned up by enabling stateful ingestion with stale entity removal.
- #17196: **(Ingestion / Sigma) Chart `InputFields` now emit resolved upstream fields only.** Previously, Sigma charts emitted self-referential `InputFields` entries for every chart column, which the DataHub UI ignored as dead edges. Sigma now derives chart field lineage from column formulas and emits only fields that resolve to an upstream workbook element or warehouse table. Downstream consumers that read raw `InputFields` aspects may see self-referential entries disappear, especially when `extract_lineage` is disabled, formulas are unavailable, or chart columns are formula-less direct passthroughs; those charts can now emit `fields: []` instead of one self-reference per chart column.
- #17296: **(Ingestion / Sigma) New `connection_to_platform_map` config for per-connection warehouse overrides.** Sigma recipes now support a `connection_to_platform_map` field keyed by Sigma connectionId (UUID from `/v2/connections`). Use it to set `env`, `platform_instance`, `convert_urns_to_lowercase`, `default_database`, and `default_schema` per connection so emitted lineage URNs match your warehouse connector. This is required for Redshift (and other warehouses where Sigma's `/v2/connections` API returns null for `database`/`schema`): without `default_database`/`default_schema` overrides, the SQL parser produces under-qualified URNs that will not match your warehouse connector's datasets. These overrides apply to all lineage paths that have a connectionId on hand — DM element → warehouse table, DM customSQL, and workbook customSQL. No action required if you use Snowflake or BigQuery with default env/platform_instance settings.
- #17347: **(Ingestion / Sigma) Workbook customSQL chart lineage is now emitted automatically.** When `extract_lineage: true` (default), charts whose data source is a customSQL definition will emit warehouse `UpstreamLineage` and column-level `FineGrainedLineage` on the next ingestion run. No configuration change is required for Snowflake and BigQuery. For Redshift, set `default_database`/`default_schema` in `connection_to_platform_map` (see #17296 above).
- #17370: **(Ingestion / Sigma) Two bug fixes with operator-visible side effects for warehouse-backed chart column lineage and DM element schema.** When `extract_lineage: true` (default): (1) Charts whose column IDs carry warehouse-native names were incorrectly emitting Sigma display names as `InputFields.fields[].schemaField.fieldPath` (e.g. `Customer Id` instead of `customer_id`). This is now fixed. Downstream consumers that matched on the display-name spelling will need to update those references after the next ingestion run. (2) A bug in DM element schema extraction was silently suppressing valid columns when sibling DM elements shared the same `columnId`. This is now fixed. Affected DM element Datasets may gain previously suppressed schema columns on the next ingestion run; column-count alerts and soft-delete policies scoped to those Datasets may fire. No configuration change is required.
- #17369: **(Ingestion / Sigma) Workbook charts that pull directly from warehouse tables now emit entity-level `ChartInfo.inputs` upstreams.** When `extract_lineage: true` (default), Sigma's BFS node type=table upstreams (direct warehouse tables, not Sigma Datasets) are now resolved to warehouse Dataset URNs and added to `chartInfo.inputs`. This is a visible behavior change: on the next ingestion run, charts that previously had empty `inputs` will now show warehouse table lineage edges in the DataHub UI if the workbook contains direct table references. For Snowflake and BigQuery, no configuration change is required. For Redshift, set `default_database` and `default_schema` in `connection_to_platform_map` (see #17296) to ensure URNs match your warehouse connector. Additionally, the 2-segment `/files` path (e.g. Redshift `Connection Root/<SCHEMA>`) is now accepted in the workbook warehouse table index; previously only 3-segment paths (e.g. Snowflake `Connection Root/<DB>/<SCHEMA>`) were accepted. The counter `chart_warehouse_unknown_connection` has been renamed to `chart_warehouse_table_name_unmatched` to reflect its actual semantics (workbook table short name not found in the index, not a connection error).
- #17276: **(Ingestion / Sigma) Sigma Data Model ingestion is now on by default.** `ingest_data_models` defaults to `true`. On the next ingestion run, new Data Model Containers and element Datasets will appear in DataHub for any Sigma tenant that has Data Models. Workbook charts that reference a DM element will also gain new `ChartInfo.inputs` entries. **Action required to opt out:** set `ingest_data_models: false` in your Sigma recipe. If you keep it enabled, update any soft-delete policy to account for the new Container and Dataset entities, and silence or raise fan-in cardinality alerts before the first run.
- **(Ingestion / Sigma — Action required) Null `DatasetUpstream.name` now tolerated.** Previously raised a Pydantic `ValidationError` warning; now counted under `chart_dataset_upstream_name_missing` with a `SourceReport.warning` titled `Sigma workbook dataset upstream dropped (name missing)`. Lineage semantics unchanged. **Action:** migrate any alert keyed on the old Pydantic warning text to the new counter or warning title.
- **(Actions / Kafka)** The default Kafka offset commit strategy for Actions has changed from **synchronous** (`async_commit_enabled: false`) to **asynchronous** (`async_commit_enabled: true`). With asynchronous commits, offsets are stored locally after each event and committed periodically by a background thread (default interval: 10 seconds via `async_commit_interval`). This provides up to **25x throughput improvement** for high-volume action pipelines. The tradeoff: on consumer crash, up to `async_commit_interval` milliseconds of events may be redelivered. All built-in actions are idempotent or tolerate redelivery, so no behavior change is expected for standard deployments. To restore the previous synchronous default for any action, add `async_commit_enabled: false` to the `source.config` section of your action YAML.
- **Docker / Prometheus (Micrometer):** When using the stock DataHub Docker `start.sh` entrypoints, GMS, MAE consumer, MCE consumer, and the frontend expose Micrometer Actuator (including `GET /actuator/prometheus` and `/actuator/health`) on container port **4319** by default (`MANAGEMENT_SERVER_PORT`), separate from the main API/UI port. Profile compose ([docker/profiles/docker-compose.gms.yml](../../docker/profiles/docker-compose.gms.yml)) **`expose`s 4319** for on-network scraping and maps **`${DATAHUB_MAPPED_GMS_MANAGEMENT_PORT:-4319}:4319`** on the host for GMS (same pattern as **`${DATAHUB_MAPPED_GMS_PORT:-8080}:8080`** for HTTP). Override `DATAHUB_GMS_MANAGEMENT_URL` in smoke tests if needed, or change the host port via `DATAHUB_MAPPED_GMS_MANAGEMENT_PORT`. Scrape from another container on the same compose network (e.g. `http://datahub-gms:4319/actuator/prometheus` as in [docker/monitoring/prometheus.yaml](../../docker/monitoring/prometheus.yaml)). MAE and MCE image **HEALTHCHECK** probes the management port first, then falls back to the main consumer port for older layouts. The JMX Prometheus Java agent remains on **4318**. If you previously scraped Micrometer from the GMS HTTP port (e.g. `8080`), update scrapes to the management listener. To keep Actuator on the main port, unset `MANAGEMENT_SERVER_PORT` in the container or set it equal to the main server port.
- (Operations / monitoring) Docker images that bundle the **JMX Prometheus Java agent** (`datahub-gms`, `datahub-frontend-react`, `datahub-mae-consumer`, `datahub-mce-consumer`, `datahub-upgrade`) now ship **`jmx_prometheus_javaagent` 1.0.1** (previously 0.20.0). The agent uses **Prometheus client_java 1.x**; upgrade scrapers and dashboards accordingly.
  - **HTTP scrape path:** Metrics are exposed at **`/metrics`**, not at **`/`**. If you scrape the JMX port directly (often **4318** when Prometheus export is enabled), set your Prometheus `metrics_path` (or Kubernetes `ServiceMonitor` / `PodMonitor` `path`) to **`/metrics`**. Anything still requesting **`/`** will receive the default HTML page, not the metrics exposition.
  - **JVM metrics:** Some built-in JVM metric **names** changed to align with OpenMetrics (for example, memory-related series). Update Grafana panels, recording rules, and alerts that referenced the old names. See the [client_java JVM migration notes](https://prometheus.github.io/client_java/migration/simpleclient/#jvm-metrics).
  - **Labels:** When multiple MBeans map to the same metric name, series may include an **`_objectname`** label; adjust queries or aggregations if you previously assumed a single series per name.
- #16723 (Ingestion) Dataplex source configuration cleanup: `filter_config.entries.dataset_pattern` was removed, use `filter_config.entries.pattern` instead; `entries_location` was removed, use `entries_locations` (list) instead.
- #16889 (Ingestion) SQL parsing: Fixed a bug where table references with 5 or more path components (e.g. `catalog.namespace.subspace.schema.table`) silently dropped middle components when resolved through the sqlglot-based parser. The previous (buggy) behavior produced truncated dataset URNs like `urn:li:dataset:(urn:li:dataPlatform:dremio,catalog.namespace.schema.table,PROD)`; after this fix, the correct URN `urn:li:dataset:(urn:li:dataPlatform:dremio,catalog.namespace.subspace.schema.table,PROD)` is produced. This primarily affects connectors that ingest deep folder hierarchies (most commonly Dremio, but also any source resolving SQL through the shared parser). After upgrading, re-ingestion will create new entities under the corrected URNs, and the previously-ingested truncated entities will be orphaned along with any tags, owners, glossary terms, or lineage attached to them. To migrate, either (a) enable stateful ingestion with stale entity removal so the next run cleans up the old URNs, or (b) manually delete the old URNs (e.g. via `datahub delete --urn ...`) before or after re-ingestion.
- (Ingestion / dbt) Assertion result mapping for dbt tests is more faithful to dbt's status semantics:
  - dbt test results with status `error` or `runtime error` (the test itself could not run due to a compilation, SQL, or infrastructure problem) are now emitted with `AssertionResult.type = ERROR` instead of `FAILURE`. Previously these were conflated with real data-quality failures.
  - dbt source freshness results with status `runtime error` are similarly emitted with `AssertionResult.type = ERROR`. Freshness status `error` (meaning the `error_after` threshold was exceeded) continues to map to `FAILURE` since it represents a legitimate verdict.
  - A new optional `AssertionResult.severity` field is populated on failure results: `LOW` for dbt `warn` (only emitted as FAILURE when `test_warnings_are_errors: true`), `HIGH` for `fail` / freshness `error`.
  - Downstream consumers (alerting, dashboards, saved searches) that filter assertion runs by `result.type == FAILURE` will no longer see infrastructure-level test failures in that set; include `type == ERROR` if you want to continue capturing them.
- #16912: **(Build / java 25)** DataHub now compiles with **java 25 JDK** and produces **Java 25 bytecode** for the main artifacts; the spark-lineage agent is the exception, targeting Java 17 bytecode for broader Spark runtime compatibility. Self-hosted builds require java 25+.
  - Spark integration upgraded from 3.3.4 to 3.5.0 (enables Spark 4.x forward compatibility and improves lineage handling for complex query plans)
  - Hadoop upgraded from 2.7.2 to 3.3.6 (addresses Hadoop CVEs, bundled with Spark 3.5+)
  - **For self-hosted deployments:** Build/compile requires java 25 JDK. Runtime environments can use Java 8+ (DataHub produces Java 8 bytecode for compatibility). Spark lineage users must upgrade to Spark 3.5.0+ if using DataHub's Spark integration.
  - **java 25 runtime configuration**: When running DataHub services with java 25, add `--add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.reflect=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED` to `JAVA_OPTS` or your JVM startup command to allow Spark lineage listener reflection-based operations. DataHub Docker images include this automatically.
- #17340: **(Docker Runtime / Java 25 LTS)** Docker images (`datahub-gms`, `datahub-mce-consumer`, `datahub-mae-consumer`, `datahub-upgrade`, `datahub-frontend-react`, `datahub-actions`, and ingestion images) now use **Java 25 LTS runtime** while maintaining **java 25 bytecode compilation** for maximum compatibility. This enables JEP 491 (virtual thread pinning fix in synchronized blocks) and other Java 25 runtime benefits without breaking build toolchain compatibility. Self-hosted users: no action required if using official Docker images. Build system remains on java 25 (Gradle 9.5.0 compatibility); custom deployments compiling from source should follow AGENTS.md for Java version strategy.
- **(Frontend / Play 3 — `DATAHUB_SECRET`)** With the Play 3 upgrade (#17214), `DATAHUB_SECRET` is wired to `play.http.secret.key`. Play 3 rejects application secrets that are unset, left as the default `changeme`, or **shorter than the minimum required for session/flash JWT signing** (default algorithm HS256 needs at least **32 bytes** of key material; see [Play Application secret](https://www.playframework.com/documentation/3.0.x/ApplicationSecret)). If `DATAHUB_SECRET` is too short, **`datahub-frontend` will fail on startup**. Before upgrading, set `DATAHUB_SECRET` to a random value of at least 32 characters (for example `openssl rand -base64 32` or `head -c 32 /dev/urandom | base64`). Helm and other production layouts typically already generate a long secret; this mainly affects ad hoc Docker Compose, copied env files, or hand-crafted short values.
- **(Ingestion / Fivetran — Lineage URN shift for multi-destination accounts).** Per-destination URN routing now reflects each destination's actual platform instead of defaulting every destination to `fivetran_log_config.destination_platform`. Previous behavior: in hybrid mode (when both `fivetran_log_config` and `api_config` are configured), every connector's destination URN was emitted with the log warehouse's platform — e.g. if the Fivetran log lives in BigQuery, all destinations were `urn:li:dataset:(bigquery, ...)` regardless of where the data actually went. New behavior: the connector calls `GET /v1/destinations/{id}` per destination and emits a URN matching the actual `service`. **Action required if you are running Fivetran in hybrid mode (`fivetran_log_config` + `api_config`) AND your account has connectors writing to multiple destination types** (e.g. some to Snowflake, some to BigQuery, some to a Managed Data Lake): existing lineage URNs will shift to the correct platform/database on the next ingest, which may break dashboards, queries, or saved searches keyed on the old (incorrectly-conflated) URNs. Audit affected URNs against your Fivetran destinations console before upgrading. To opt out and preserve the old behavior, pin each non-default destination explicitly via `destination_to_platform_instance.<destination_id>.platform` (and `database` for relational platforms) — declarative overrides always win over discovery. Single-destination accounts and recipes that already pin every destination explicitly are unaffected.
- #17466: **(Ingestion / two-tier SQL sources — stored procedure ingestion overhaul.)** Two changes to two-tier SQL connectors (MySQL, MariaDB, Hive, Clickhouse, Teradata, and any other source that extends `TwoTierSQLAlchemySource`):

  1. **URN shape changed (breaking).** Stored-procedure `DataFlow` and `DataJob` URNs no longer duplicate the database name. The flow name now resolves to `{database}.stored_procedures` instead of `{database}.{database}.stored_procedures`. For example, a MariaDB procedure in `test_db` previously emitted `urn:li:dataFlow:(mariadb,test_db.test_db.stored_procedures,PROD)` and now emits `urn:li:dataFlow:(mariadb,test_db.stored_procedures,PROD)`; the corresponding `dataJob` URNs shift accordingly.
  2. **Stored-procedure lineage now actually runs for MySQL/MariaDB (additive).** Native SQL procedures in MySQL/MariaDB store `NULL` in `information_schema.ROUTINES.EXTERNAL_LANGUAGE`, which silently skipped lineage extraction. With this release, `language` defaults to `SQL` when unset and the parser runs over the procedure body. Existing MySQL/MariaDB procedures will start emitting `dataJobInputOutput` aspects with `inputDatasets`, `outputDatasets`, and `fineGrainedLineages` on the next ingestion run. No config change required.

  **What you need to do:** after upgrading, re-run ingestion. Existing `DataFlow` / `DataJob` entities under the old (duplicated) URNs will be orphaned; if you have stateful ingestion with stale-entity removal enabled, the next run will soft-delete them. Otherwise, clean them up with the GraphQL `removeEntities` mutation or the CLI. Any dashboards, saved searches, alerts, or downstream tooling that reference the old `*.{database}.{database}.stored_procedures.*` URNs need to be updated to the new format. Three-tier sources (Postgres, Oracle, MSSQL, DB2, Snowflake, …) are unaffected by the URN change; they already gated procedure language correctly so the lineage change is also a no-op for them.

- #16873 (Ingestion) Unity Catalog (Databricks) connector now emits ownership and datasetProperties as UPSERT (full replace) by default, instead of incremental PATCH. This means each ingestion run will re-state the complete ownership and properties for each dataset. If you rely on the previous additive/merge behavior (e.g., manually added owners surviving ingestion runs), set `incremental_ownership: true` and/or `incremental_properties: true` in your recipe config.

### Known Issues

- **(Operations / Elasticsearch 8) Spurious mappings reindex on every Helm upgrade.** Deployments backed by **Elasticsearch 8.x** may trigger a full index mappings reindex on **every** system-update run (including each Helm upgrade), even when no authored mapping change was shipped. ES8 persists mappings differently than DataHub's authored definitions (for example injecting `type: object` on nested object fields), so the index builder detects spurious drift and schedules reindex work repeatedly. This is most likely when **`ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`** (including Docker quickstart, which enables it for initial index builds). **Workaround:** Let the **first** system-update after install or upgrade finish so indices are created, then set **`ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=false`** on **`datahub-gms`** and **`datahub-upgrade`** before later Helm upgrades until a fixed release is available.

### Potential Downtime

- **System-update / Elasticsearch:** Upgrades that trigger reindexing, incremental index migration, or optional Elasticsearch ZDU (#16887) can run for an extended period depending on catalog size. Reindex duration was improved (#16949). Elasticsearch 8 deployments with mappings reindex enabled may repeat unnecessary reindex work on every Helm upgrade — see **Known Issues** above. Helm upgrades without `--atomic` may report failure while background reindex jobs continue — allow system-update to finish before retrying. See **Helm Notes** under the [0.10.0](#0100) section below for timeout guidance patterns.
- **First deploy after bootstrap moves:** Entity Types ingestion moved to system-update (see Breaking Changes). Expect additional system-update work on the first upgrade after this release.
- **Aspect schema version sweep (#16930):** Large deployments may observe background migration activity during upgrade; plan maintenance windows accordingly.

### Deprecations

- **(Build / Gradle)** Legacy Gradle properties for overriding artifact download URLs are deprecated in favour of the `datahub.dependencies.*` namespace. Old properties are still honoured but will be removed in a future release. See [Custom Repositories](../developers.md#custom-repositories).

  | Legacy property                                         | Replacement                                     |
  | ------------------------------------------------------- | ----------------------------------------------- |
  | `apacheMavenRepositoryUrl`, `mavenCentralRepositoryUrl` | `datahub.dependencies.maven.central`            |
  | `confluentMavenRepositoryUrl`                           | `datahub.dependencies.maven.confluent`          |
  | `linkedinOpenSourceRepositoryUrl`                       | `datahub.dependencies.maven.linkedinOpenSource` |
  | `nodeDistBaseUrl`                                       | `datahub.dependencies.node.distBaseUrl`         |
  | `githubMirrorUrl`                                       | `datahub.dependencies.github.baseURL`           |
  | `pipMirrorUrl`                                          | `datahub.dependencies.python.pipMirrorUrl`      |
  | `pipExtraIndexUrls`                                     | `datahub.dependencies.python.pipExtraIndexUrl`  |

- **(Operations / Helm)** Per-workload monitoring configuration is deprecated in favor of cluster-wide settings (`global.datahub.monitoring`).
- **(Operations / Helm)** Enable global.datahub.systemUpdate.consolidatedUpgrade so upgrades run through the consolidated system-update path and the chart no longer relies on separate one-off setup jobs (e.g. mysql/ES setup jobs) for that flow.
- (Ingestion / dbt) The `test_warnings_are_errors` default will change from `false` to `true` in a future release. Once assertion result consumers can filter by severity, `warn` test statuses will always emit as `FAILURE` with `severity: LOW`, and the flag itself will be deprecated. To adopt the forthcoming behavior today, set `test_warnings_are_errors: true` in your dbt recipe.
- (Automations / Glossary Term AI) The Glossary Term AI automation has been deprecated. This capability will be replaced in an upcoming release.

### Other Notable Changes

- **(Ingestion / Snowflake) Internal Marketplace support:** The Snowflake connector now ingests Snowflake Internal Marketplace (private data exchange) listings as DataHub Data Products. Enable with `marketplace.enabled: true`; choose direction via `marketplace.marketplace_mode: consumer | provider | both` (default `consumer`). Each listing becomes a Data Product entity with assets, ownership, structured properties, and optional usage statistics from `SNOWFLAKE.DATA_SHARING_USAGE.LISTING_TELEMETRY_DAILY`. Requires the `SHOW AVAILABLE LISTINGS` privilege (and `IMPORTED PRIVILEGES ON DATABASE snowflake` granted to the user for `provider`/`both`).
- #17450 (Ingestion / Snowflake) Opt-in `structured_properties_write_mode: patch` on the Snowflake source preserves UI- and pipeline-added structured properties across ingestion runs. Default remains `upsert` (recipe-as-source-of-truth, current behaviour). When set to `patch`, properties removed from the recipe no longer propagate to DataHub — clean those up via the UI or API. The helper `add_structured_properties_to_entity_wu` gains an opt-in `write_mode` parameter; all existing callers (third-party connectors included) keep their current UPSERT behaviour. Requires the server-side TemplateUtil fix in #17449 to be deployed for `patch` mode to work end-to-end.
- #17449 (GMS) Fix server-side handling of `PATCH` ops whose JSON Pointer path ends in `/` (e.g. `/tags/<urn>/`). Parsson previously threw `JsonException` on these paths when the targeted aspect did not yet exist, breaking unattributed `addTag`/`addTerm`/`addOwner`/`setNumberProperty` on fresh entities. No wire-format change and no client-side action required.
- **(Security / CWE-200)** Error responses from GMS (GraphQL, OpenAPI) and the Play frontend proxy no longer leak internal Java class names, Jackson source locations, or stack traces. Previously, a malformed JSON request to `/api/v2/graphql` could return detailed internal information such as `com.fasterxml.jackson.core.JsonParseException` and `StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` in the HTTP response body. All error responses now return sanitized messages (e.g. `"Invalid JSON format"`, `"Malformed request body"`, `"Bad Request"`). The frontend now uses a custom `HttpErrorHandler` that returns JSON instead of Play's default HTML error pages. **Configuration:** The frontend error handler is enabled automatically via `play.http.errorHandler` in `application.conf`. GMS error sanitization is applied in `GlobalControllerExceptionHandler` and the global `ObjectMapper` explicitly disables `StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` for defense in depth. No operator action is required; internal exception details remain in server-side logs for debugging.
- #17086 (Ingestion / Sigma) Intra-workbook element-to-element lineage is now emitted via `ChartInfo.inputEdges`. On the next ingestion run, new chart→chart edges will appear in the lineage graph for any Sigma workbook where one element feeds another. This is additive — no existing dataset or warehouse lineage edges are removed.
- #16358 (Ingestion / dbt) **dbt URN lowercasing is now configurable via `convert_urns_to_lowercase`.** Previously, dbt unconditionally lowercased all target-platform URNs with no way to disable it. This caused lineage breaks with case-sensitive platforms like BigQuery when table names contained uppercase characters (e.g. `AM100` lowercased to `am100`). The default is `true` (preserving existing behavior). Users on case-sensitive platforms like BigQuery should set `convert_urns_to_lowercase: false` in their dbt recipe to preserve original identifier casing.
- (Frontend) The OIDC post-login redirect cookie (`REDIRECT_URL`) format has changed. It now stores a plain Base64-encoded URL string instead of the previous serialized format. Any in-flight `REDIRECT_URL` cookies set before the upgrade will fail to decode; affected users will be redirected to the DataHub home page (`/`) after their next SSO login instead of the page they originally requested. No action is required — users simply log in again and the new cookie format takes effect automatically.
- **(Operations / Helm)** Added `global.datahub.monitoring.metricsMode` with three modes: `legacy` (default), `jmx_and_actuator`, and `actuator_only`, so JMX vs Spring Boot Actuator scraping can be chosen cluster-wide. See the [Micrometer transition plan](../advanced/monitoring.md#micrometer-transition-plan).
- #16619 **(Operations / Helm)** Added a `Cleanup` upgrade that tears down all DataHub-owned infrastructure resources (Elasticsearch indices, Kafka topics, SQL database and users). It is designed to run as a Helm **pre-delete hook** so that `helm uninstall` leaves no DataHub-specific state on shared infrastructure. Each component (ES, Kafka, SQL) can be disabled independently via environment variables (`CLEANUP_ELASTICSEARCH_ENABLED`, `CLEANUP_KAFKA_ENABLED`, `CLEANUP_SQL_ENABLED`; all default to `true`). Elasticsearch cleanup uses scoped `IndexConvention` patterns to enumerate only DataHub-owned indices — it does **not** issue a wildcard `DELETE /*` that would be dangerous on shared clusters without an index prefix configured.
- #16879 (Ingestion) PowerBI: When `convert_lineage_urns_to_lowercase` is enabled, column-level lineage and upstream dataset URNs are now consistently lowercased. Previously, only parts of the URN were lowercased, which could cause lineage mismatches. After upgrading, re-running ingestion will emit corrected URNs.
- #17033 (Ingestion / MongoDB) `system.*` collections (e.g. `system.profile`, `system.views`) are now excluded from ingestion by default via the new `excludeSystemCollections` option (default: `true`). If you were relying on ingesting system collections, set `excludeSystemCollections: false` in your recipe. The `read` role is now sufficient for all standard ingestion use cases; `dbAdmin` is only required if `excludeSystemCollections` is disabled and MongoDB profiling is enabled.
- #16871 (Ingestion) Postgres stored procedures: The `dataTransformLogic.queryStatement.value` for Postgres stored procedures now contains only the SQL body (from `pg_proc.prosrc`) instead of the full `CREATE OR REPLACE PROCEDURE ... AS $$ ... $$` wrapper previously returned by `pg_get_functiondef()`. This change enables lineage extraction (the parser previously skipped the `CREATE` wrapper), but may affect custom tooling that parsed the full DDL from this field. Additionally, the `language` field is now normalized to uppercase (e.g. `"SQL"` instead of `"sql"`).
- **(Security / GMS)** Profile image URLs (`pictureLink`) on user and group profiles are now validated server-side. Only HTTPS URLs pointing to public (non-internal) hosts are accepted. Existing stored URLs are unaffected, but any new profile image update via the UI, GraphQL, or REST API that uses `http://`, `javascript:`, `data:`, `file:`, or points to a private/internal network address (localhost, 127.0.0.1, 169.254.169.254, RFC 1918 ranges) will be rejected. If you rely on HTTP image URLs for profile pictures (e.g. from an internal image server), those URLs must be migrated to HTTPS before upgrading. The default avatar relative path (`assets/…`) continues to work.
- #17271 **(Ingestion / ClickHouse) New opt-in column profiling backend (`profiling.method: sqlalchemy`).** The default Great Expectations profiler issues `CREATE TEMPORARY TABLE ... AS SELECT` (when `custom_sql`, `limit`, or `offset` is set), but ClickHouse temporary tables are session-scoped, so the follow-up read on a different pooled connection raises `UNKNOWN_TABLE`. Set `profiling: { method: sqlalchemy }` in your ClickHouse recipe to route through a SQLAlchemy-based profiler that never creates temp tables and uses ClickHouse-native aggregates (`uniq()`, `quantile()`, `stddevSamp()`). The default is unchanged (`ge`); existing recipes are not affected. Note: `custom_sql`, `limit`, and `offset` are not supported on the SQLAlchemy path — a warning is emitted and full-table profiling is used instead.
- #17191 (Ingestion / Airflow plugin) OpenLineage Dataset names that contain a literal `"None"` segment — typically produced by Apache Airflow providers that build dataset names with f-strings like `f"{database}.{self.schema}.{self.table}"` without a `None` guard (notably `S3ToRedshiftOperator` when `schema` is unset) — are now sanitized before the DataHub URN is constructed. Lineage edges from these operators will therefore stitch to the same URN that DataHub's native ingestion sources (e.g. the Redshift source) emit for the same physical table, instead of producing orphan `urn:li:dataset:(...,db.None.schema.tbl,PROD)` entities. A `WARNING` is logged at most once per worker process from `datahub_airflow_plugin._datahub_ol_adapter` so the offending operator can be tracked down upstream without log spam. Orphan URNs created before upgrading are not removed automatically — see the new [Orphan dataset URNs containing `.None.`](../lineage/airflow.md#orphan-dataset-urns-containing-none) section in the Airflow lineage docs for cleanup guidance.
- (Ingestion / Fabric OneLake) The `queryinsights` schema is now excluded from table and view discovery alongside `INFORMATION_SCHEMA` and `sys`. Fabric Warehouse's Microsoft-managed Query Insights views (`exec_requests_history`, `long_running_queries`, etc.) are no longer ingested as user datasets. This is additive cleanup for most deployments.
- #17380 (Ingestion / Databricks Unity Catalog) New opt-in flag `include_metric_views` (default `false`) for Unity Catalog Metric Views. When enabled, metric views are emitted with subtype `Metric View` (instead of `Table`), their YAML body is preserved as a `ViewProperties` aspect with `viewLanguage: YAML`, and upstream lineage is derived from the YAML `source` and `joins[].source` fields. Lineage resolution supports 3-part (`catalog.schema.table`) and 2-part (`schema.table`, resolved against the metric view's own catalog) identifiers as well as backtick-quoted parts; 1-part names and SQL subqueries fall back to the existing table-lineage REST API. Column-level lineage is emitted from each `dimensions[].expr` / `measures[].expr` using the Databricks SQL dialect (controlled by the existing `include_column_lineage` flag, which is on by default). Schema fields are tagged `Dimension` or `Measure` when their names match the YAML; per-column descriptions are taken from `dimensions[].description` / `measures[].description` when present and otherwise fall back to the Unity Catalog column comment; the top-level `filter` field surfaces as a `metric_view_filter` custom property; and `materialization: materialized` drives `ViewProperties.materialized = true`. On the opt-in path, the noisy Spark engine config snapshot Unity Catalog injects as `view.sqlConfig.spark.*` custom properties (~150 entries per view) is filtered out — other `view.*` properties and Databricks' own `metric_view.*` properties pass through unchanged. The flag remains `false` by default so the upgrade is byte-for-byte identical to the previous release. Requires a `databricks-sdk` recent enough to expose `TableType.METRIC_VIEW` (older SDKs short-circuit silently and the flag has no effect; a startup warning is emitted in that case).

**New ingestion sources**

- #11838 Aerospike
- #13217 Airbyte
- #15913 StarRocks
- #15966 Matillion
- #16218 Apache Flink (metadata and lineage)
- #16426 dlt (data load tool)
- #16472 Pinecone Vector DB
- #16564 Omni BI platform (INCUBATING)
- #16646 Microsoft Fabric Data Factory
- #17467 pg_queue metadata-ingestion sink and Actions event source

**Connector and platform enhancements**

- #16505 (Ingestion / Glue) JDBC upstream lineage for Glue jobs
- #16562 (Ingestion / Glue) Iceberg lineage
- #16636 (Ingestion / Glue) `Job` subtype on Glue jobs
- #16515 (Ingestion / Kafka Connect) Column-level lineage for sink connectors and field-level transform support
- #16348 (Ingestion / BigQuery) External table metadata enrichment (format, URIs, compression, max bad records)
- #16621 (Ingestion / Power BI) `browsePathsV2` hierarchy for tables, tiles, and pages under parent dashboards
- #16616 (Ingestion / Power BI) `Sql.Databases` M-Query data access function support
- #16486 (SDK) Configurable connection pool settings on REST emitter
- #16798 (Ingestion) Multi-entity domain and ownership transformers
- #16044 (Ingestion / dbt) Extract and emit stats from `catalog.json`
- #17284 (Ingestion / Fabric OneLake) Query usage extraction from `queryinsights`
- #17475 (Ingestion / Confluence) Page body HTML converted to Markdown via markdownify

**Frontend and security**

- #17277 (Frontend) Content-Security-Policy via Play `CSPFilter`
- #17468 (Frontend) Collapsible nav redesign and home hero toggler
- (Frontend) Semantic color tokens migration across entity, lineage, home, and settings surfaces (use `theme.colors.*` tokens per theming guidelines)
- #17487 (Security) Home page templates/module scope validation
- #17489 (Security) URL validation before rendering external links in the app

**Operations**

- #17393 (Kubernetes) KEDA-aware scaling support in `KubernetesController`
- #17431 (Search) Timeseries write throttle for Elasticsearch index updates
- #17456 (Docker) Published DataHub Postgres extensions image

## v1.5.0

Requirements:

- Helm Chart: 0.9.0

### Breaking Changes

- #16341 (Ingestion) SQL parsing: View query IDs are now generated using a SHA-256 hash instead of URL-encoding the view URN. This affects all connectors that use view lineage tracking (Snowflake, Oracle, BigQuery, Postgres, MySQL, Hive, Trino, ClickHouse, DB2, Dremio, SQL Server, and others). Previously, query entities had URNs like `urn:li:query:view_urn%3Ali%3Adataset%3A%28...%29`; they now use `urn:li:query:view_<sha256hash>`. After upgrading, the old URL-encoded query entities will become stale and orphaned. To clean them up, enable stateful ingestion with stale entity removal in your recipe and re-run ingestion.
- #16685:(Ingestion) PowerBI M-Query lineage extraction has been rewritten using Microsoft's official `@microsoft/powerquery-parser`. As part of this change, the `native_query_parsing: false` configuration flag now suppresses only expressions containing `Value.NativeQuery`. Previously it suppressed all M-Query lineage extraction. Users who set this flag to block all lineage extraction will now see lineage produced for non-NativeQuery sources (Snowflake, PostgreSQL, MSSQL, etc.). To restore the suppress-all behaviour, add a `table_pattern.deny` rule in your recipe.
- #16396: Oracle connector: When connecting via `service_name` to a multitenant Oracle database, the database name used in URNs will now reflect the Pluggable Database (PDB) name instead of the Container Database (CDB) name. In Oracle Multitenant architecture, a CDB is the top-level container (e.g. `cdb`) and a PDB is an individual tenant database within it (e.g. `mypdb`); `service_name` typically routes to the PDB, so the PDB name is the correct identifier for your datasets. This affects both dataset URNs (when `add_database_name_to_urn: true`) and database/schema container URNs (always, since containers always include the database name). If your existing metadata was ingested with the old CDB-based URNs, re-ingesting will create new entities under the corrected URNs. To preserve the old URN shape and avoid re-creating entities, set `urn_db_name` explicitly in your recipe to match your previous CDB name.
- #16628 (Ingestion) Fabric OneLake source: Workspace containers now use the `fabric` platform instead of `fabric-onelake`. This changes workspace container URNs and the `dataPlatformInstance.platform` emitted for workspace entities. Lakehouse, warehouse, schema, and dataset entities remain on `fabric-onelake`.
- **Retention service disabled: only current version retained.** When the retention service is not enabled (not configured or unavailable), the write path now retains only the current version (version 0) and does not create version-history rows. Previously, version history was still written when retention was disabled. **Impact:** Deployments that run without retention enabled will no longer accumulate aspect version history; only the latest aspect value is stored. **Migration:** Enable and configure the retention service (e.g. ingest retention policies from `boot/retention.yaml`) if you need version history for any entity/aspect.
- #16134: Java 17 Runtime Required - DataHub now compiles to Java 17 bytecode (previously Java 11). All Docker images already ship with Java 17 runtime. Self-hosted users must ensure their runtime environment uses Java 17+. The Maven artifact name remains `datahub-client-java8` for backward compatibility, but now requires Java 17+ at runtime. This change also includes:
  - Spark integration upgraded from 3.0.3 to 3.3.4 (minimum version required for Java 17 support)
  - Hadoop upgraded from 2.7.2 to 3.3.6 (addresses Hadoop CVEs, bundled with Spark 3.3+)
  - Note: If you're a self-hosted user still running Java 11, you must upgrade to Java 17 before deploying this release. Spark lineage users must upgrade to Spark 3.3.0+.
- (Frontend) CustomHttpClientFactory now restricts TLS to 1.2 and 1.3 only when using a custom truststore; TLS 1.0 and 1.1 are disabled for security. If the frontend uses a custom truststore to reach GMS or an IdP that only supports TLS 1.0/1.1, those connections will fail until the server is upgraded to support at least TLS 1.2.
- #16176: Vertex AI Source - Two breaking changes:
  1. **Pipeline URN structure changed**: Previously, each pipeline run created a new DataFlow entity. Now, Vertex AI pipelines are modeled as stable DataFlow entities (one per pipeline template), with DataJobs for tasks and DataProcessInstances for individual runs. This enables proper incremental lineage aggregation. Pipeline URNs now use the compiled pipeline spec name (`pipelineInfo.name`, e.g. the `@pipeline(name="...")` argument in Kubeflow Pipelines) as the stable identifier; non-Kubeflow pipelines fall back to `display_name` with any timestamp suffix stripped. After upgrading, existing pipeline entities will appear as separate entities from new ingestion runs. To clean up old entities, enable stateful ingestion with stale entity removal.
  2. **ML Metadata extraction now enabled by default**: Enhanced ML Metadata extraction for CustomJob lineage, hyperparameters, metrics, and model evaluations is now enabled by default. This requires additional GCP permissions: `aiplatform.metadataStores.get`, `aiplatform.metadataStores.list`, `aiplatform.executions.get`, and `aiplatform.executions.list`. If these permissions are missing, the connector gracefully falls back with warnings. To disable these features, set `use_ml_metadata_for_lineage: false`, `extract_execution_metrics: false`, and `include_evaluations: false`.
- #16149 (Ingestion) DataHub source: now uses URN pattern filtering to exclude environment-specific entities by default. This prevents copying credentials and creating invalid entities.
  - **Default behavior change**: Previously `exclude_aspects` contained `dataHubIngestionSourceInfo`, `dataHubSecretValue`, `dataHubExecutionRequestInput`, `globalSettingsInfo`. Now `urn_pattern.deny` contains `urn:li:dataHubIngestionSource:.*`, `urn:li:dataHubSecret:.*`, `urn:li:globalSettings:.*`, `urn:li:dataHubExecutionRequest:.*` to exclude entire entity types instead of individual aspects.
  - **Note**: If you override `urn_pattern` or `exclude_aspects` in recipe, carefully configure them based on your requirements to avoid syncing sensitive data or creating invalid entities. Recommended to keep new defaults.
- #16333 (Ingestion) Sigma: Owner urns are now created from the email address of the user. Any existing references to the urns of firstName_lastName will break.
- (Ingestion) Kafka Connect: The Debezium SQL Server connector now reports its platform as `mssql` instead of `sqlserver`, matching DataHub's canonical platform name. This fixes column-level lineage when using `use_schema_resolver: true`, as the SchemaResolver now correctly queries for `platform=mssql`. If you have `platform_instance_map` or `connect_to_platform_map` entries keyed on `"sqlserver"` for Debezium SQL Server connectors, update them to use `"mssql"` instead.
- #16385 Default token signing key and salt have been removed from `metadata-service/configuration/src/main/resources/application.yaml`. It is recommended to set `authentication.tokenService.signingKey` or env var `DATAHUB_TOKEN_SERVICE_SIGNING_KEY` and `authentication.tokenService.salt` or env var `DATAHUB_TOKEN_SERVICE_SALT` before starting DataHub. Refer the linked pages to know this is handled for [local development](../developers.md) and [CLI quickstart](../quickstart.md).
  - If you are using helm to deploy DataHub you should be unaffected as the helm charts don't use the default values in application.yaml but rather generate a random secret to use.
  - IMPACT: Due to the change in signing keys for local development and quickstart, PATs generated before this release will be invalidated and will need to be regenerated in those instances.
- #16453 (Ingestion) dbt Cloud: Auto-discovery now ingests all production jobs by default, regardless of the "Generate docs on run" setting. Previously, jobs without `generate_docs=True` were silently skipped. If you rely on the old behavior (only ingesting jobs with doc generation enabled), add `require_generate_docs: true` under `auto_discovery` in your recipe.
- #16342 (Timeline API) The backend `ChangeCategory` enum value `OWNER` has been renamed to `OWNERSHIP` to match the GraphQL `ChangeCategoryType` enum (which has always used `OWNERSHIP`). Clients calling the REST API (`/timeline`) with `OWNER` will still work (backward-compatible alias). The GraphQL schema is unchanged and only recognizes `OWNERSHIP`. **Entity Change Events** (Actions `EntityChangeEvent_v1`, Cloud Entity Events API, EventBridge) serialize this enum into the JSON `category` field, so new events emit `"category": "OWNERSHIP"`. Filters and automations that still match `OWNER` will miss those events and should be updated.
- #15744: The `emit_mcps()` method on `DataHubRestEmitter` now returns `List[TraceData]` instead of `int`. Previously it returned the number of chunks/batches sent. Now it returns a list of `TraceData` objects (one per batch) containing trace IDs for debugging and status checking. To get the previous chunk count, use `len(result)` on the returned list. Additionally, `emit_mcp()` now returns `Optional[TraceData]` instead of `None`.
- #16680 (Frontend) The V1 UI theme is now officially sunset. All new features and patches going forward will be on the V2 UI (`THEME_V2_ENABLED=true`). If you are a customer of DataHub Cloud, or started using DataHub after February 2025 (or kept your clone/fork's environment variables in-sync with upstream since then), then this is already your default experience and you do not need to change anything.
  - To ensure you are experiencing the latest features of DataHub, please ensure the GMS environment variables `THEME_V2_ENABLED` and `THEME_V2_DEFAULT` are set to `true` and `THEME_V2_TOGGLEABLE` is set to `false`.
  - If you are using helm to deploy Datahub, ensure `datahub-gms.theme_v2.enabled` and `datahub-gms.theme_v2.default` are both set to `true` in `values.yaml`.

### Known Issues

### Potential Downtime

### Deprecations

- #16176: Vertex AI Source - The `region` configuration field is deprecated in favor of `regions` (list type). The `region` field continues to work for backward compatibility.
- #16176: Vertex AI Source - Partition handling behavior will change in a future major version. Currently, `normalize_external_dataset_paths` defaults to `false`, meaning partitioned paths like `gs://bucket/data/year=2024/month=01/` create separate dataset entities. In the next major version, this will default to `true`, normalizing paths to `gs://bucket/data/` for stable dataset URNs with lineage aggregation across partitions. To opt-in to the new behavior now, set `normalize_external_dataset_paths: true` in your configuration.
- #16375: Vertex AI Source - The `project_id` (singular) configuration field is deprecated in favor of `project_ids` (list). The field is automatically migrated at startup — no immediate action required. Update your recipe to use `project_ids: ["my-project"]` to silence the deprecation warning. `project_id` will be removed in a future major release.

### Other Notable Changes

- #16317 (Ingestion) Looker/LookML: The `tag_measures_and_dimensions` config is now correctly honored. Previously, setting it to `false` had no effect — Dimension/Measure/Temporal tags were always added to schema fields. After this fix, setting `tag_measures_and_dimensions: false` will remove those tags and prepend the field type to the description instead (e.g., `"Dimension. My field"`). If you had this config set to `false` but were relying on the tags being present, be aware they will now be removed as intended.
- #15270 (Ingestion) Browse paths: When `platform_instance` is configured, DataFlow and DataJob entities now receive a `browsePathsV2` aspect with the platform instance as the root path. Previously, these entities had no browse path from ingestion and the backend would place them in a generic "Default" folder, causing entities from multiple platform instances to be mixed together. This affects sources like Fivetran, Glue, and Kafka-Connect that emit DataFlow/DataJob entities with `platform_instance`. Sources without `platform_instance` configured are unaffected.
- #16339 (Ingestion) Migrating Python dependency declarations from `setup.py` to `pyproject.toml` (PEP 621). `setup.py` remains the source of truth for editing dependencies for now; `pyproject.toml` is auto-generated from it via `./gradlew :metadata-ingestion:updateLockFile`. Sync verification (`./gradlew :metadata-ingestion:verifyPyprojectSync`) runs automatically during `check` and `buildWheel`. `setup.py` will be deprecated in a future release in favor of `pyproject.toml` as the sole dependency source.
- #16358 (Ingestion) dbt: Added `convert_urns_to_lowercase` config option for dbt ingestion (both dbt-core and dbt-cloud). When enabled, dbt platform URNs are lowercased, preventing duplicate entities caused by schema name casing differences (e.g., `app_sales` vs `APP_SALES`). This is an opt-in flag (default: `false` for all platforms). Recommended for case-insensitive platforms like Snowflake or BigQuery where dbt manifests may contain mixed-case identifiers.
- **Kubernetes: optional scale-down during system-update.** When the system-update job runs in a Kubernetes cluster, an optional Java-based step can scale down deployments (by label selector, e.g. MAE/MCE) and set environment variables on other deployments (by label selector, e.g. GMS) before blocking upgrades (e.g. reindex), then restore them after. Scale-down is conditional: it runs only when a blocking upgrade (such as BuildIndices when reindex is needed) requires it. Rollout and scale-down operations run in parallel. State is stored in a ConfigMap; if retries are exceeded, the step restores state, deletes the ConfigMap, and fails. The Java implementation is disabled by default; enable via Helm (`datahubSystemUpdate.scaleDown.useJavaImplementation`) and the job env vars described in [Environment variables](../deploy/environment-vars.md#kubernetes-scale-down-system-update). Outside Kubernetes or when disabled, the step is a no-op.
- #16176: Vertex AI Source Connector - Additional improvements beyond breaking changes:
  - Cross-platform lineage to external data sources (GCS, BigQuery, S3, Azure Blob Storage, Snowflake) referenced in training jobs, with configurable platform instances via `platform_instance_map` to ensure URNs match native connectors
  - UI organization improved with hierarchical folders: model versions appear under their model group folders, and pipeline tasks nest under their parent pipelines
  - Enhanced lineage relationships: direct model→dataset relationships via TrainingData aspect; experiment run→model outputs and pipeline task run→model/dataset lineage via DataProcessInstance aspects
  - For performance with large projects (1000+ training jobs), use stateful ingestion (recommended) which only processes new/changed resources on subsequent runs. Limits like `max_training_jobs_per_type` control which resources are processed and sent to DataHub (most recently updated N items)
  - Optional `platform_instance` configuration field for environments running multiple Vertex AI instances
  - Existing ingestion configurations continue to work without modification, and URNs remain unchanged unless `platform_instance` is explicitly configured
- #16142: Oracle ingestion: Fixed database container naming when using `service_name` instead of `database` configuration. Previously, Oracle containers had no name (only an ID) when using `service_name` with `data_dictionary_mode: ALL` (the default). Container URNs will change for affected users as the database name is now properly populated in the container GUID. If stateful ingestion is enabled, running ingestion with the latest CLI version will automatically clean up the old containers and create properly named ones. This fix also ensures database names are normalized consistently with schema and table names.
- #16300 (Ingestion) Mode connector: Performance improvements for large Mode workspaces including concurrent API fetching, response caching, and SQL parsing optimizations. Column-level lineage now emits table-level lineage as a fallback when column-level parsing times out.
- #16300 (Ingestion) SQL parsing: Join resolution for queries involving CTEs and subqueries was optimized to avoid expensive deep-copy operations that caused significant slowdowns on complex queries. This affects all connectors that use SQL-based lineage (Snowflake, BigQuery, dbt, Mode, Redshift, etc.). The new approach directly walks SQL scope sources to resolve physical tables, replacing the previous indirect column-tracing fallback. This produces more accurate join metadata — for example, unused CTEs are now correctly excluded from join tables. In rare edge cases with unusual CTE patterns, join metadata may differ from previous results, but the new output better reflects the actual query structure.
- #15741: New RDF ingestion source.
- #15735: New Snowplow ingestion source.
- #15249: New Apache Doris ingestion source.
- #16236 (Ingestion) dbt: Support for ingesting dbt semantic models.
- #16483 / #16445 (Ingestion) Kafka Connect: Added support for Debezium and Confluent JDBC sink connectors; the connector image bundles a JVM via jdk4py so a system Java installation is not required for Kafka Connect ingestion.
- #16292 (Ingestion) Trino: Column-level lineage on upstream datasets via the connector.
- #16443 (Ingestion) Iceberg: Optional ingestion-time domain assignment configuration.
- #13232 (Ingestion) BigQuery: Added `convert_column_urns_to_lowercase` configuration option (opt-in).
- #16568 (Ingestion) Power BI: `extract_column_level_lineage` is enabled by default for richer lineage; disable in the recipe if you need the previous behavior.
- #16387 / #16388: Assets can be associated with multiple data products (backend and UI).
- #16365: Policies can target resources by Glossary Terms and Groups.
- #16207: Domain-scoped policies can include assets in child domains.
- #16303 (Ingestion) Sigma: Workbook filtering in addition to workspace filtering.
- #16100 (Ingestion) Snowflake: Metadata pattern pushdown and table type filtering to reduce warehouse metadata queries.
- #16310 (Ingestion) Kafka source: Optional configuration to disable Avro schema name validation.
- #16471 (CLI) `datahub search` with semantic search, query projection, and agent-context integration.
- #15744 (SDK) Trace IDs are exposed for `SYNC_PRIMARY` and `ASYNC` emit modes on the REST emitter.
- #16529 (Ingestion) Great Expectations and SQLAlchemy-based profilers are brought to feature parity.
- #16355: Elasticsearch reindex and index-creation paths include additional retry behavior for resilience.
- #16489 / #16498: Ingestion Docker images and builds use pinned transitive dependencies (`uv.lock`, `constraints.txt`) for more reproducible installs.
- #16165 (Ingestion) Configurable report sample sizes and richer failure logging for ingestion reports.
- #15855 (Ingestion) dbt: Support for ingesting dbt exposures.
- #16058 (Ingestion) Snowflake: Support for ingesting external data metric function (DMF) assertions.
- #16265 (Ingestion) Azure Data Factory: Column lineage extraction for Copy activity.
- #16235 (Ingestion) Airflow plugin: Multi-statement SQL parsing support for lineage extraction.

## v1.5.0.1

Patch release for the Actions image packaging.

- #16781 (Actions): The `datahub-actions` Docker image bundles dedicated virtualenvs for `datahub-gc` and `datahub-documents`.

## v1.5.0.2

Patch release focused on dependency and security updates (Java stack, Python ingestion, observability).

- #16829 / #16828: Spring bumped to 6.2.17 and Netty to 4.1.132.Final.
- #16950: Patched Rhino, Logback, and Commons Lang3 for CVEs.
- OpenTelemetry API/SDK and instrumentation upgraded (Docker images use `opentelemetry-javaagent` 2.27.0; JMX Prometheus agent unchanged at 0.20.0); addresses CVE-2026-33701.
- #16822 / #16868 / #16955: Python ingestion dependency fixes (CVE-2024-27459), raised `pyOpenSSL` floor with expanded security constraints, and LiteLLM 1.83.0 for CVE-2026-35030.

### Bug Fixes

- #15748 (Ingestion) PowerBI: Reverted `create_corp_user` default back to `True` (was changed to `False` in v1.5.0). Customers on v1.5.0 or v1.5.0.1 with stateful ingestion enabled and without explicitly setting `ownership.create_corp_user: true` in their recipe may have had PowerBI-discovered users soft-deleted.

  **Remediation** — if users were already soft-deleted, restore them using one of:

  - Re-ingest from your authoritative source (LDAP/Okta/SCIM) — recommended.
  - CLI: `datahub delete --urn "urn:li:corpuser:<email>" --soft --undelete` for each affected user.
  - Python SDK: emit `StatusClass(removed=False)` for each affected user URN.

  **Behavior with `create_corp_user: true` (new default):**
  PowerBI creates CorpUser entities with display name and email. These are marked as non-primary (`is_primary_source=False`), so stateful ingestion will **not** soft-delete them if they disappear from PowerBI. Note: PowerBI user info may overwrite richer profiles from authoritative sources like LDAP/Okta. If this is a concern, follow the migration steps below to switch to `false`.

  **If you want `create_corp_user: false`** (to avoid overwriting LDAP/Okta profiles):
  Do **not** switch directly to `false` — this will cause the same soft-deletion bug. Instead:

  1. Upgrade to this version and run **at least one ingestion** with `create_corp_user: true` (the default). This updates the stateful ingestion checkpoint to mark user URNs as non-primary.
  2. After that run completes, set `ownership.create_corp_user: false` in your recipe.
  3. On subsequent runs, users will no longer be emitted, but stateful ingestion will safely skip them (they were already marked non-primary in the checkpoint).

  Skipping step 1 and going directly to `false` means the checkpoint still has users marked as primary from the old code, and stateful ingestion will soft-delete them.

## v1.5.0.7

Patch release focused on dependency and security updates.

- OpenTelemetry bumped to 1.62.0 (CVE-2026-45292).
- Jackson `jackson-core` 2.21.3; Parquet stack aligned to 1.17.1.
- #17504: Exclude `grpc-netty-shaded`; align `reactor-netty`.
- #17386: Vert.x 4.5.27 (CVE-2026-6860).
- #17452: Sanitize GMS/frontend API error responses (CWE-200).
- #17489: Validate URLs before rendering links in the app.
- #17487: Fix home page templates/module scope hijacking.
- #17453: Python ingestion `ujson` >= 5.12.1 (CVE-2026-44660).
- #17277: Content-Security-Policy via Play `CSPFilter` on the frontend.

## v1.5.0.6

Patch release focused on image maintenance.

- Remove bundled `kubectl` from the `datahub-upgrade` Docker image.

## v1.5.0.5

Patch release focused on Java dependency CVE fixes.

- #17352: Netty 4.2.13.Final (CVE-2026-41417 and related).
- #17330: Hadoop third-party, Netty, and gRPC CVE hygiene.
- Spring Boot 3.5.14 (CVE-2026-40973).
- Spring Framework 6.2.18 (CVE-2026-22740).

## v1.5.0.4

Patch release focused on HTTP client CVE remediation.

- #17323: Apache `httpclient5` 5.6.1 (CVE-2026-40542).

## v1.5.0.3

Patch release focused on security and dependency updates (Play frontend and Java stack, Python ingestion), OIDC and native sign-up fixes, and Docker/CI maintenance.

- #17030: Jetty upgrade with refreshed Gradle lockfiles.
- #17114: Reactor Netty 1.2.17.
- #17112: Apache Shiro 2.1.0 (CVE-2026-23903).
- #17110: pac4j 6.4.1 (CVE-2026-40458).
- #17113: Hibernate Validator upgrade (CVE-2025-35036).
- #17132: jakarta.mail 1.6.8 (CVE-2025-7962).
- #17140: OpenTelemetry Java agent 2.27.0.
- #17152: `maven-artifact` 3.9.15.
- #17092: Python `cryptography` raised to >= 46.0.7.
- #17116: Ingestion lockfile updates for aiohttp, pytest, and tighter declared bounds.
- #17131: Ingestion constraints for Authlib (>= 1.6.11) and pypdf (>= 6.10.2) addressing GHSA-jj8c-mmj3-mmgv and GHSA-4pxv-j86v-mhcw.
- Docker-bundled Python virtualenvs: `lxml` version floor for CVE-2026-41066.
- #17045: `constraints.txt` included in lock file materialization for more reproducible ingestion installs.
- #17182: `locked` datahub-actions removes pip/uv

### Notable Changes

- datahub-actions default **base image** updated (override with **`BASE_IMAGE`**)

### Bug Fixes

- #17032: OIDC post-login redirect cookie handling.
- Play Framework: add `play-java-forms` at runtime for native sign-up email validation; smoke tests use valid email addresses for those flows.
- Shiro/pac4j: `AuthModule` refactored so the runtime no longer depends on `master`-only build artifacts for authentication wiring.

### Build, Docker, and Tooling

- #17156: Slimmer `datahub-actions` image build; test-only dependency moves; documentation updates for redacting certain Excel-sourced content.
- #17133: `datahub-upgrade` image bundles kubectl v1.35.4.
- macOS: pin JPype1 below 1.7.0 so dependency resolution keeps compatible wheels on Apple Silicon (reflected in ingestion `constraints.txt`).
- CI: pin remaining GitHub Actions to full commit SHAs for supply-chain hardening.

## v1.4.0

### Breaking Changes

- Python 3.9 support has been dropped. All Python modules now require Python 3.10 or later. This affects `acryl-datahub`, `acryl-datahub-airflow-plugin`, `acryl-datahub-dagster-plugin`, `acryl-datahub-gx-plugin`, `prefect-datahub`, and `acryl-datahub-actions`. Upgrade to Python 3.10+ before upgrading these packages.
- #15930: The Airflow plugin's kill switch for Airflow 2.x now uses environment variables instead of Airflow Variables. If you were using `airflow variables set datahub_airflow_plugin_disable_listener true` to disable the plugin, you must now use `export AIRFLOW_VAR_DATAHUB_AIRFLOW_PLUGIN_DISABLE_LISTENER=true` instead.
- #15877: The LDAP ingestion source now enforces TLS certificate verification by default (`tls_verify: true`). This prevents Man-in-the-Middle attacks (CWE-295) but may break existing configurations using self-signed certificates. To restore the previous behavior, explicitly set `tls_verify: false` in your recipe.
- #15748: PowerBI ingestion source `create_corp_user` default changed from `True` to `False`. Previously, PowerBI would create user entities by default, potentially overwriting existing user profiles from LDAP/Okta. Now, PowerBI emits ownership URNs only (soft references) by default. To restore previous behavior, explicitly set `ownership.create_corp_user: true` in your recipe. **Migration note**: If upgrading and users appear with incomplete profiles, re-ingest from your authoritative source (LDAP/Okta/SCIM). Additionally, when `create_corp_user: true`, the connector now emits both `CorpUserKeyClass` and `CorpUserInfoClass` (was only `CorpUserKeyClass`), providing complete user metadata. **Stateful ingestion note**: User entities created by PowerBI are now marked as non-primary (`is_primary_source=False`), so they will NOT be soft-deleted by stateful ingestion when they disappear. This prevents accidental deletion of users who may also exist in LDAP/Okta/SCIM.
- #15415: MLModel and MLModelGroup search field mapping has been updated to resolve duplicate field name conflicts. Existing entities will be automatically reindexed in the background after upgrade. New MLModel and MLModelGroup entities ingested after the upgrade will work immediately.
- #15397: Grafana ingestion source dataset granularity changed from per-datasource to per-panel (per visual). This improves lineage accuracy by ensuring each panel's query results in a unique dataset entity with precise upstream/downstream connections. Dataset URN format changed from `{ds_type}.{ds_uid}` to `{ds_type}.{ds_uid}.{dashboard_uid}.{panel_id}`. This means all existing Grafana dataset entities will have different URNs. If stateful ingestion is enabled, running ingestion with the latest CLI version will automatically clean up old entities and create new ones. Otherwise, we recommend soft deleting all Grafana datasets via the DataHub CLI: `datahub delete --platform grafana --soft` and then re-ingesting with the latest CLI version.
- #15005: `SqlParsingBuilder` is removed, use `SqlParsingAggregator` instead
- #14710: LookML ingestion source migrated to SDKv2 resulting in:
  - `browsePaths` aspect replaced with `browsePathsV2`
  - Only emits MCPs
- #14693: Looker ingestion source migrated to SDKv2, resulting in:
  - `browsePaths` aspect replaced with `browsePathsV2`
  - In `Dashboard` entity and `dashboardInfo` aspect, `charts` property (deprecated) is replaced with `chartEdges`
  - Only emits MCPs
- #16023: In PowerBI, Container URNs change for users with `platform_instance` configured, as this PR now passes `platform_instance` to dataset containers (affects GUID generation). The `env` parameter addition is harmless as it's excluded from GUID calculation. Stateful ingestion will soft-delete old containers and create new ones on the next run. Dataset entities and their lineage are unaffected.
- #16067: Oracle stored procedure URN format has been corrected to match table URN format. For most users (using `service_name` or `database` without `add_database_name_to_urn: true`), stored procedure DataJob URNs will change from `database.schema.stored_procedures` to `schema.stored_procedures`. This fixes a URN mismatch that prevented stored procedure lineage from working. Stateful ingestion will soft-delete old stored procedure entities and create new ones with correct lineage on the next run. Users with `database` config parameter and `add_database_name_to_urn: true` are unaffected.

### Deprecations

- (CLI) The `--use-password` flag in `datahub init` command is deprecated. Token generation is now automatically detected when both `--username` and `--password` are provided together. The flag continues to work for backward compatibility but will be removed in a future release.

### Other Notable Changes

- #15262: (Ingestion) The Metabase ingestion source has been improved with several robustness and performance enhancements:
  - Collection name sanitization now properly handles special characters (e.g., `"Sales & Marketing"` → `metabase_collection_sales_marketing`)
  - Added recursion depth protection to prevent stack overflow from circular card references
  - Optimized collection API calls with caching to eliminate N+1 query problems (up to 620x performance improvement for large deployments)
  - Improved error reporting to differentiate expected 404 errors from authentication/permission issues
  - Consolidated duplicate lineage extraction logic for better maintainability
  - Optimized model extraction to reduce duplicate API calls
  - Recipes must provide `api_key`, or both `username` and `password`; blank values are rejected. `connect_uri` should include a scheme (`http://` or `https://`); a host-only value is treated as `http://`.
- (Ingestion) BigQuery source: Improved `dataset_pattern` filtering to apply earlier in the ingestion pipeline, reducing unnecessary API calls to BigQuery for datasets that will be filtered out.
- #15714: Kafka topic partition counts can now automatically be increased during upgrades if configured values exceed existing partition counts. Set `DATAHUB_AUTO_INCREASE_PARTITIONS=true` to enable.
- (CLI) Added `--extra-env` option to `datahub ingest deploy` command to pass environment variables as comma-separated KEY=VALUE pairs (e.g., `--extra-env "VAR1=value1,VAR2=value2"`). These are stored in the ingestion source configuration and made available to the executor at runtime.
- #14968: Added an ingestion source for IBM Db2 databases.
- #15824: The Databricks ingestion source now additionally supports authentication via M2M OAuth or Databricks unified authentication. The Azure authentication method now supports profiling as well as ingesting lineage from system tables.
- #16067: Oracle ingestion source improvements: Added procedure-to-procedure lineage support, improved PL/SQL parsing for control flow keywords (WHILE, LOOP, EXCEPTION, etc.), fixed overloaded procedure handling, and added distinct subtypes for functions vs procedures. Stored procedures and functions now have proper container hierarchy (Database → Schema → Flow) matching tables and views. Both functions and procedures are organized in the same `{schema}.stored_procedures` container (consistent with PostgreSQL, MySQL, and Snowflake), with individual subtypes to distinguish them.

## 1.3.0

### Breaking Changes

- #14580: (Ingestion) The redshift lineage v1 implementation (`RedshiftLineageExtractor`) has been removed, as lineage v2 (`RedshiftSqlLineageV2`) implementation has been default for a while already. As an effect `use_lineage_v2` config has also been removed along with all lineage v1 references and tests have been updated to v2 implementation. This should not impact most users as change is isolated in redshift ingestion source only.
- #14014: The `acryl-datahub` now requires pydantic v2. Support for pydantic v1 has been dropped and users must upgrade to pydantic v2 when using DataHub python package.
  - As a side effect, this upgrade in pydantic version has implicit consequences for `iceberg` ingestion source. If it is run from CLI and `datahub` CLI was installed with all extras (`acryl-datahub[all]`), then `pyiceberg` has been kept at `0.4.0` version in such environment, just to satisfy the pydantic v1 restriction. However now, `pyiceberg` will be installed in the newest available version. While this is a breaking change in the behaviour, versions `>0.4.0` have been used for some time by Managed Ingestion.
  - Additionally, there have been changes to the catalog connection configuration details - especially for AWS-based catalogs and warehouses, the properties `profile_name`, `region_name`, `aws_access_key_id`, `aws_secret_access_key`, and `aws_session_token` were deprecated and removed in version `0.8.0`. To check whether your configuration will work, consult https://py.iceberg.apache.org/configuration/#catalogs. Because of that, `pyiceberg` dependency has been restricted to be `0.8.0` at least.
  - Anyway, **there are no changes needed for iceberg recipes orchestrated via the Managed Ingestion UI**
- The `acryl-datahub-airflow-plugin` now requires specifying the appropriate installation extra based on your Airflow version due to different OpenLineage dependencies:
  - **For Airflow 2.x (2.7+)**: Install with `pip install 'acryl-datahub-airflow-plugin[airflow2]'`
  - **For Airflow 3.x (3.0+)**: Install with `pip install 'acryl-datahub-airflow-plugin[airflow3]'`
  - **For Airflow 3.0.x specifically**: You'll also need to bump pydantic: `pip install 'acryl-datahub-airflow-plugin[airflow3]' 'pydantic>=2.11.8'`
  - Installing without the appropriate extra will result in missing OpenLineage dependencies and lineage extraction will not work properly. The plugin automatically detects your Airflow version and uses the appropriate integration once the correct extra is installed.
- Auto-detection for SearchClientShim requires permission for the cluster info endpoint on ElasticSearch/OpenSearch. If you are using a restrictive account to access your cluster, you may need to directly configure the engine type rather than relying on auto-detection. These are the two environment variables needed to be configured for GMS as well as MCE & MAE consumers (available in helm charts as well):
  - ELASTICSEARCH_SHIM_ENGINE_TYPE & ELASTICSEARCH_SHIM_AUTO_DETECT (.Values.global.elasticsearch.engineType and .Values.global.elasticsearch.autoDetect respectively for helm)
  - Allowed values: ELASTICSEARCH_SHIM_ENGINE_TYPE["ELASTICSEARCH_7", "ELASTICSEARCH_8", "OPENSEARCH_2", "AUTO_DETECT"] , ELASTICSEARCH_SHIM_AUTO_DETECT["true","false"]

### Known Issues

### Potential Downtime

- #15226: Requires reindexing the query entity index on upgrade. Depending on the size of this index, upgrade times may vary.

### Deprecations

### Other Notable Changes

- Airflow 3.x Support: The `acryl-datahub-airflow-plugin` now supports Apache Airflow 3.x while maintaining backward compatibility with Airflow 2.5+. Key changes include:
  - **Kill Switch Migration**: The plugin's kill switch behavior has changed between versions:
    - **Airflow 2.x**: Continue using Airflow Variables to disable the plugin (set the Airflow Variable `datahub_airflow_plugin_disable_listener` to `true`)
    - **Airflow 3.x**: Use environment variable `AIRFLOW_VAR_DATAHUB_AIRFLOW_PLUGIN_DISABLE_LISTENER=true` to disable the plugin. This change is required to comply with Airflow 3.x's strict database access restrictions during listener initialization.
  - **Configuration Changes**: Airflow 3.x moved some configuration keys (e.g., `WEBSERVER__BASE_URL` → `API__BASE_URL`). The plugin automatically detects and uses the correct configuration for each version.
  - **SubDAG Removal**: SubDAG support has been removed in Airflow 3.x. Users should migrate to TaskGroups for visual grouping of tasks.
  - **New SQLParser Integration**: Airflow 3.x uses a unified SQLParser patch architecture for lineage extraction, replacing operator-specific extractors. This provides better consistency and column-level lineage across all SQL operators.
- #15118: (Ingestion) The Oracle source now includes stored procedures, functions, packages, and materialized views with automatic lineage generation. Use `procedure_pattern` to filter procedures if needed. See the Oracle source documentation for permissions and configuration details.
- #14717: The Tableau ingestion source now enables `extract_lineage_from_unsupported_custom_sql_queries` by default. This improves the quality of lineage extracted by using DataHub's SQL parser in cases where the Tableau Catalog API fails to return lineage for Custom SQL queries.
- #14824: DataHub now supports CDC (Change Data Capture) mode for generating MetadataChangeLogs with guaranteed ordering based on database transaction commits. CDC mode is optional and disabled by default. When enabled via `CDC_MCL_PROCESSING_ENABLED=true`, MCLs are generated from Debezium-captured database changes rather than directly from GMS. This provides stronger ordering guarantees and decoupled processing. Requires MySQL 5.7+ or PostgreSQL 10+ with replication enabled. See [CDC Configuration Guide](configure-cdc.md) for setup instructions.
- Added multi-client search engine shim for Elasticsearch and OpenSearch support. This enables DataHub to work with ES 7.17 (with API compatibility mode for ES 8.x servers), ES 8.x, and OpenSearch 2.x through a unified interface. The shim includes auto-detection of search engine types and backward compatibility with existing RestHighLevelClient usage. See [elasticsearch-search-client-shim.md](./elasticsearch-search-client-shim.md) for configuration details.
- #14953: Unity Catalog ingestion source now supports extracting usage query history from the `system.query.history` table for improved performance with large query volumes. The new `usage_data_source` configuration (default: `AUTO`) automatically uses system tables when `warehouse_id` is configured, otherwise falls back to the REST API. This change is **not breaking** as the `AUTO` mode gracefully handles configurations without `warehouse_id` by using the existing REST API approach. Users can explicitly force system tables mode by setting `usage_data_source: SYSTEM_TABLES` (requires SELECT permission on `system.query.history`) or continue using the REST API with `usage_data_source: API`.

## 1.2.0

### Breaking Changes

- All DataHub Python packages now require Python 3.9+. This affects the following packages:
  - `acryl-datahub` (DataHub CLI and SDK)
  - `acryl-datahub-actions`
  - `acryl-datahub-airflow-plugin`
  - `acryl-datahub-prefect-plugin`
  - `acryl-datahub-gx-plugin`
  - `acryl-datahub-dagster-plugin` (already required Python 3.9+)
- #13619: The `acryl-datahub-airflow-plugin` has dropped support for Airflow versions less than 2.7.
- #14054: The v1 plugin in `acryl-datahub-airflow-plugin` has been removed. The v2 plugin has been the default for a while already, so this should not impact most users. Users who were explicitly setting `DATAHUB_AIRFLOW_PLUGIN_USE_V1_PLUGIN=true` will need to either upgrade or pin to an older version to continue using the v1 plugin.
- #14015: In the sql-queries source, the `default_dialect` configuration parameter has been renamed to `override_dialect`. This also affects the Python SDK methods:
  - `DataHubGraph.parse_sql_lineage(default_dialect=...)` → `DataHubGraph.parse_sql_lineage(override_dialect=...)`
  - `LineageClient.add_lineage_via_sql(default_dialect=...)` → `LineageClient.add_lineage_via_sql(override_dialect=...)`
- #14059: The `acryl-datahub-gx-plugin` now requires pydantic v2, which means the effective minimum supported version of GX is 0.17.15 (from Sept 2023).
- #13601: The `use_queries_v2` flag is now enabled by default for Snowflake and BigQuery ingestion. This improves the quality of lineage and quantity of queries extracted.

### Known Issues

- Internal Schema Registry - The internal schema registry does not supply a compatible schema for older MCP messages. The short term recommendation is to process all MCPs before upgrading to this release.

### Potential Downtime

### Deprecations

- #13858: For folks using `bigquery` and `redshift` connectors please update `schema_pattern` to match against fully qualified schema name `<database_name>.<schema_name>` and set config `match_fully_qualified_names : True`. Current default `match_fully_qualified_names: False` is only to maintain backward compatibility. The config option `match_fully_qualified_names` will be removed in future and the default behavior will be like `match_fully_qualified_names: True`.

### Other Notable Changes

- The `acryl-datahub-actions` package now requires Pydantic V2, while it previously was compatible with both Pydantic V1 and V2.
- #14123: Adds a new environment variable `DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES` to control batch size limits when using the RestEmitter in ingestions. Default is 15MB but configurable.

## 1.1.0

### Breaking Changes

- #12795: slack source v2 - now ingests all user and channels. Make sure the ingestion source and GMS are on the same version of DataHub.
- #13004: The `acryl-datahub-airflow-plugin` dropped support for Airflow 2.3 and 2.4.
- #13186: NoCode Migration Removed - This code hasn't been required in many years. If needed, a user should upgrade to DataHub 1.0.x prior to upgrading to a later version.
- #13397: `async_flag` removed from rest emitter, replaced with emit mode ASYNC
- #13120: DataHub Actions Integration: Moved datahub-actions into OSS DataHub. Users building their own DataHub Actions docker images can now build from the OSS project.

### Known Issues

- #13397: Ingestion Rest Emitter
  - ASYNC_WAIT/ASYNC - Async modes are impacted by kafka lag.
  - SYNC_WAIT - Only available with OpenAPI ingestion
- OpenAPI Reports OpenAPI Spec 3.1.0 when it only supports 3.0.1

### Potential Downtime

### Deprecations

### Other Notable Changes

- SDK Improvements: Added URN to URL helpers, lineage client, ML model support, and search enhancements.
- Connector Improvements: Significant enhancements to PowerBI, Superset, MLflow, and Redshift connectors.
- New Connectors: Added connectors for Hex notebooks and VertexAI.
- Iceberg Connector Refactoring: The Iceberg connector has been completely refactored to use MCPWs instead of MCEs.
- Entity Subtypes Model Change: The addition of subtypes to most entities.
- #13151 #13255: UI Search Bar Redesign: search bar with new autocomplete functionality has been added.
- #12976: Edit Lineage Feature: Added ability to edit lineage directly in the UI.
- #12983 #13107: Manage Tags Interface: Added a dedicated "Manage Tags" navigation page.
- #13361: Theme Support: Added foundation for basic theme support with primary color configuration.
- #13165 - OpenAPI v3 Patching Improvements
- #13397 - Ingestion Rest Emitter - Added EmitMode parameter for write guarantees.
  - SYNC_WAIT: Synchronously updates the primary storage (SQL) but asynchronously updates search storage (Elasticsearch). Provides a balance between consistency and performance. Suitable for updates that need to be immediately reflected in direct entity retrievals but where search index consistency can be slightly delayed.
  - SYNC_PRIMARY: Synchronously updates the primary storage (SQL) but asynchronously updates search storage (Elasticsearch). Provides a balance between consistency and performance. Suitable for updates that need to be immediately reflected in direct entity retrievals but where search index consistency can be slightly delayed.
  - ASYNC: Queues the metadata change for asynchronous processing and returns immediately. The client continues execution without waiting for the change to be fully processed. Best for high-throughput scenarios where eventual consistency is acceptable.
  - ASYNC_WAIT: Queues the metadata change asynchronously but blocks until confirmation that the write has been fully persisted. More efficient than fully synchronous operations due to backend parallelization and batching while still providing strong consistency guarantees. Useful when you need confirmation of successful persistence without sacrificing performance.
- #13426 - Added support for extracting column transformation logic when using `use_queries_v2` with warehouse ingestion.
- #13499 - Added ELASTICSEARCH_MIN_SEARCH_FILTER_LENGTH configuration for ElasticSearch index config. If modified from the default, this configuration can have significant impact on search performance if changed and will trigger reindexing causing large delays in updates. Most users will not want to modify this.

## 1.0.0

### Breaking Changes

- #12673: Business Glossary ID generation has been modified to handle special characters and URL cleaning. When `enable_auto_id` is false (default), IDs are now generated by cleaning the name (converting spaces to hyphens, removing special characters except periods which are used as path separators) while preserving case. This may result in different IDs being generated for terms with special characters.

- #12580: The OpenAPI source handled nesting incorrectly. 12580 fixes it to create proper nested field paths, however, this will re-write the incorrect schemas of existing OpenAPI runs.

- #12408: The `platform` field in the DataPlatformInstance GraphQL type is removed. Clients need to retrieve the platform via the optional `dataPlatformInstance` field.

- #12671: The `priority` field of the Incident entity is changed from an integer to an enum. This field was previously completely unused in UI and API, so this change should not affect existing deployments.

- #12716: Fix the `platform_instance` being added twice to the URN. If you want to have the previous behavior back, you need to add your platform_instance twice (i.e. `plat.plat`).

- #12797: Previously endpoints when used in ASYNC mode would not validate URNs, entity & aspect names immediately. Starting with this release, even in ASYNC mode, these requests will be returned with http code 4xx. This includes URN, Entity Type names, Entity & Aspect names.

### Known Issues

- #12601: Jetty 12 introduces a stricter handling of url encoding. We are currently applying a workaround to prevent a regression, while technically breaking the official specifications.
- #12714: API Tracing requires at least one mutation of the aspect being updated using this version of DataHub.
- #12797: See Breaking Change above. Entity Type names are case sensitive, this will result in 4xx exceptions when this rule is violated.
- Python SDK v1.0.0.3 - direct accesses to the `server_config` property on `DataHubRestEmitter` can throw an unknown attribute error if `test_connection` is not called prior to directly accessing it as the default empty map initialization was removed. This is resolved in v1.1.0.

### Potential Downtime

### Deprecations

### Other Notable Changes

- #12641: Adds a new MCP validator that prevents deletes of any `CorpUser` entity that has a newly introduced `CorpUserInfo#system` flag set to true.
- #12433: Fixes the searchable annotations in the model supporting `Dashboard` to `Dashboard` lineage within the `DashboardInfo` aspect. Mainly, users of Sigma and PowerBI Apps ingestion may be affected by this adjustment. Consequently, a [reindex](https://docs.datahub.com/docs/how/restore-indices/) will be automatically triggered during the system upgrade.

## 0.15.0

- OpenAPI Update: PIT Keep Alive parameter added to scroll endpoints. NOTE: This parameter requires the `pointInTimeCreationEnabled` feature flag to be enabled and the `elasticSearch.implementation` configuration to be `elasticsearch`. This feature is not supported for OpenSearch at this time and the parameter will not be respected without both of these set.
- OpenAPI Update 2: Previously there was an incorrectly marked parameter named `sort` on the generic list entities endpoint for v3. This parameter is deprecated and only supports a single string value while the documentation indicates it supports a list of strings. This documentation error has been fixed and the correct field, `sortCriteria`, is now documented which supports a list of strings.

### Known Issues

- Persistence Exception: No Rows Updated may occur if a transaction does not change any aspect's data.

### Breaking Changes

- #12223: For dbt Cloud ingestion, the "View in dbt" link will point at the "Explore" page in the dbt Cloud UI. You can revert to the old behavior of linking to the dbt Cloud IDE by setting `external_url_mode: ide".
- #12191 - Configs `include_view_lineage` and `include_view_column_lineage` are removed from snowflake ingestion source. View and External Table DDL lineage will always be ingested when definitions are available.
- #12181 - Configs `include_view_lineage`, `include_view_column_lineage` and `lineage_parse_view_ddl` are removed from bigquery ingestion source. View and Snapshot lineage will always be ingested when definitions are available.
- #12077: `Kafka` source no longer ingests schemas from schema registry as separate entities by default, set `ingest_schemas_as_entities` to `true` to ingest them
- #11486 - Criterion's `value` parameter has been previously deprecated. Use of `value` instead of `values` is no longer supported and will be completely removed on the next major version.
- #11484 - Metadata service authentication enabled by default
- #11484 - Rest API authorization enabled by default
- #10472 - `SANDBOX` added as a FabricType. No rollbacks allowed once metadata with this fabric type is added without manual cleanups in databases.
- #11619 - schema field/column paths can no longer be empty strings
- #11619 - schema field/column paths can no longer be duplicated within the schema
- #11570 - The `DatahubClientConfig`'s server field no longer defaults to `http://localhost:8080`. Be sure to explicitly set this.
- #11570 - If a `datahub_api` is explicitly passed to a stateful ingestion config provider, it will be used. We previously ignored it if the pipeline context also had a graph object.
- #11518 - DataHub Garbage Collection: Various entities that are soft-deleted (after 10d) or are timeseries _entities_ (dataprocess, execution requests) will be removed automatically using logic in the `datahub-gc` ingestion source.
- #12020 - Removed `sql_parser` configuration from the Redash source, as Redash now exclusively uses the sqlglot-based parser for lineage extraction.
- #12020 - Removed `datahub.utilities.sql_parser`, `datahub.utilities.sql_parser_base` and `datahub.utilities.sql_lineage_parser_impl` module along with `SqlLineageSQLParser` and `DefaultSQLParser`. Use `create_lineage_sql_parsed_result` from `datahub.sql_parsing.sqlglot_lineage` module instead.
- #12067 - Default behavior of DataJobPatchBuilder in Python sdk has been
  changed to NOT fill out `created` and `lastModified` auditstamps by default
  for input and output dataset edges. This should not have any user-observable
  impact (time-based lineage viz will still continue working based on observed time), but could break assumptions previously being made by clients.
- #12158 - Users provisioned with `user.props` will need to be enabled before login in order to be granted access to DataHub.
- #13273 - When using Opensearch, we will use 'zstd-no-dict' codec instead of 'default'. Elasticsearch still uses 'default'

### Potential Downtime

### Deprecations

- #12056: The DataHub Airflow plugin no longer supports Airflow 2.1 and Airflow 2.2.
- #11701: The Fivetran `sources_to_database` field is deprecated in favor of setting directly within `sources_to_platform_instance.<key>.database`.
- #11560 - The PowerBI ingestion source configuration option include_workspace_name_in_dataset_urn determines whether the workspace name is included in the PowerBI dataset's URN.<br/> PowerBI allows to have identical name of semantic model and their tables across the workspace, It will overwrite the semantic model in-case of multi-workspace ingestion.<br/>
  Entity urn with `include_workspace_name_in_dataset_urn: false`

  ```
   urn:li:dataset:(urn:li:dataPlatform:powerbi,[<PlatformInstance>.]<SemanticModelName>.<TableName>,<ENV>)
  ```

  Entity urn with `include_workspace_name_in_dataset_urn: true`

  ```
   urn:li:dataset:(urn:li:dataPlatform:powerbi,[<PlatformInstance>.].<WorkspaceName>.<SemanticModelName>.<TableName>,<ENV>)
  ```

  The config `include_workspace_name_in_dataset_urn` is default to `false` for backward compatibility, However, we recommend enabling this flag after performing the necessary cleanup.
  If stateful ingestion is enabled, running ingestion with the latest CLI version will handle the cleanup automatically. Otherwise, we recommend soft deleting all powerbi data via the DataHub CLI:
  `datahub delete --platform powerbi --soft` and then re-ingest with the latest CLI version, ensuring the `include_workspace_name_in_dataset_urn` configuration is set to true.

### Other Notable Changes

- #12236: Data flow and data job entities may additionally produce container aspect that will require a corresponding upgrade of server. Otherwise server can reject the aspect.
- #12056: The DataHub Airflow plugin now defaults to the v2 plugin implementation.
- #11742: For PowerBi ingestion, `use_powerbi_email` is now enabled by default when extracting ownership information.
- #11549 - Manage Operations Privilege is extended from throttle control to all system management and operations APIs.

## 0.14.1

### Breaking Changes

- #9857 (#10773) `lower` method was removed from `get_db_name` of `SQLAlchemySource` class. This change will affect the urns of all related to `SQLAlchemySource` entities.

  Old `urn`, where `data_base_name` is `Some_Database`:

  ```
  - urn:li:dataJob:(urn:li:dataFlow:(mssql,demodata.Foo.stored_procedures,PROD),Proc.With.SpecialChar)
  ```

  New `urn`, where `data_base_name` is `Some_Database`:

  ```
  - urn:li:dataJob:(urn:li:dataFlow:(mssql,DemoData.Foo.stored_procedures,PROD),Proc.With.SpecialChar)
  ```

  Re-running with stateful ingestion should automatically clear up the entities with old URNS and add entities with new URNs, therefore not duplicating the containers or jobs.

- #11313 - `datahub get` will no longer return a key aspect for entities that don't exist.
- #11369 - The default datahub-rest sink mode has been changed to `ASYNC_BATCH`. This requires a server with version 0.14.0+.
- #11214 Container properties aspect will produce an additional field that will require a corresponding upgrade of server. Otherwise server can reject the aspects.
- #10190 - `extractor_config.set_system_metadata` of `datahub` source has been moved to be a top level config in the recipe under `flags.set_system_metadata`

### Potential Downtime

### Deprecations

### Other Notable Changes

- Downgrade to previous version is not automatically supported.
- Data Product Properties Unset side effect introduced
  - Previously, Data Products could be set as linked to multiple Datasets if modified directly via the REST API rather than linked through the UI or GraphQL. This side effect aligns the REST API behavior with the GraphQL behavior by introducing a side effect that enforces the 1-to-1 constraint between Data Products and Datasets
  - NOTE: There is a pathological pattern of writes for Data Products that can introduce issues with write processing that can occur with this side effect. If you are constantly changing all of the Datasets associated with a Data Product back and forth between multiple Data Products it will result in a high volume of writes due to the need to unset previous associations.

## 0.14.0.2

### Breaking Changes

- Protobuf CLI will no longer create binary encoded protoc custom properties. Flag added `-protocProp` in case this
  behavior is required.
- #10814 Data flow info and data job info aspect will produce an additional field that will require a corresponding upgrade of server. Otherwise server can reject the aspects.
- #10868 - OpenAPI V3 - Creation of aspects will need to be wrapped within a `value` key and the API is now symmetric with respect to input and outputs.

Example Global Tags Aspect:

Previous:

```json
{
  "tags": [
    {
      "tag": "string",
      "context": "string"
    }
  ]
}
```

New (optional fields `systemMetadata` and `headers`):

```json
{
  "value": {
    "tags": [
      {
        "tag": "string",
        "context": "string"
      }
    ]
  },
  "systemMetadata": {},
  "headers": {}
}
```

- #10858 Profiling configuration for Glue source has been updated.

  Previously, the configuration was:

  ```yaml
  profiling: {}
  ```

  Now, it needs to be:

  ```yaml
  profiling:
    enabled: true
  ```

### Potential Downtime

### Deprecations

- OpenAPI v1: OpenAPI v1 is collectively defined as all endpoints which are not prefixed with `/v2` or `/v3`. The v1 endpoints
  will be deprecated in no less than 6 months. Endpoints will be replaced with equivalents in the `/v2` or `/v3` APIs.
  No loss of functionality expected unless explicitly mentioned in Breaking Changes.

### Other Notable Changes

- #10498 - Tableau ingestion can now be configured to ingest multiple sites at once and add the sites as containers. The feature is currently only available for Tableau Server.
- #10466 - Extends configuration in `~/.datahubenv` to match `DatahubClientConfig` object definition. See full configuration in https://docs.datahub.com/docs/python-sdk/clients/. The CLI should now respect the updated configurations specified in `~/.datahubenv` across its functions and utilities. This means that for systems where ssl certification is disabled, setting `disable_ssl_verification: true` in `~./datahubenv` will apply to all CLI calls.
- #11002 - We will not auto-generate a `~/.datahubenv` file. You must either run `datahub init` to create that file, or set environment variables so that the config is loaded.
- #11023 - Added a new parameter to datahub's `put` cli command: `--run-id`. This parameter is useful to associate a given write to an ingestion process. A use-case can be mimic transformers when a transformer for aspect being written does not exist.
- #11051 - Ingestion reports will now trim the summary text to a maximum of 800k characters to avoid generating `dataHubExecutionRequestResult` that are too large for GMS to handle.

## 0.13.3

### Breaking Changes

- #10419 - `aws_region` is now a required configuration in the DynamoDB connector. The connector will no longer loop through all AWS regions; instead, it will only use the region passed into the recipe configuration.
- #10389 - Custom validators, mutators, side-effects dropped a previously required constructor
- #10472 - `RVW` added as a FabricType. No rollbacks allowed once metadata with this fabric type is added without manual cleanups in databases.

### Potential Downtime

### Deprecations

### Other Notable Change

## 0.13.1

### Breaking Changes

- #9934 and #10075 - Stateful ingestion is now enabled by default if a `pipeline_name` is set and either a datahub-rest sink or `datahub_api` is specified. It will still be disabled by default when any other sink type is used or if there is no pipeline name set.
- #10002 - The `DataHubGraph` client no longer makes a request to the backend during initialization. If you want to preserve the old behavior, call `graph.test_connection()` after constructing the client.
- #10026 - The dbt `use_compiled_code` option has been removed, because we now support capturing both source and compiled dbt SQL. This can be configured using `include_compiled_code`, which will be default enabled in 0.13.1.
- #10055 - Assertion entities generated by dbt are now associated with the dbt dataset entity, and not the entity in the data warehouse.
- #10090 - For Redshift ingestion, `use_lineage_v2` is now enabled by default.
- #10147 - For looker ingestion, the browse paths for looker Dashboard, Chart, View, Explore have been updated to align with Looker UI. This does not affect URNs or lineage but primarily affects (improves) browsing experience.
- #10164 - For dbt ingestion, `entities_enabled.model_performance` and `include_compiled_code` are now both enabled by default. Upgrading dbt ingestion will also require upgrading the backend to 0.13.1.
- #10066 - For view access controls, `SEARCH_AUTHORIZATION_ENABLED` replaced by `VIEW_AUTHORIZATION_ENABLED` to more accurately represent the feature.
- #8231 - Google Analytics 3 has been fully sunsetted by Google as of July 2023, so we now support GA4 thanks to this PR and no longer support GA3 (which would have been broken since last year anyways).
- #10278 - Renaming Presto-On-Hive Source to Hive Metastore source to reflect better its purpose

### Potential Downtime

### Deprecations

### Other Notable Changes

## 0.13.0

### Breaking Changes

- Updating MySQL version for quickstarts to 8.2, may cause quickstart issues for existing instances.
- Neo4j 5.x, may require migration from 4.x
- Build requires JDK17 (Runtime Java 11)
- Build requires Docker Compose > 2.20
- #9731 - The `acryl-datahub` CLI now requires Python 3.8+
- #9601 - The Unity Catalog(UC) ingestion source config `include_metastore` is now disabled by default. This change will affect the urns of all entities in the workspace.<br/>
  Entity Hierarchy with `include_metastore: true` (Old)

  ```
  - UC Metastore
    - Catalog
      - Schema
        - Table
  ```

  Entity Hierarchy with `include_metastore: false` (New)

  ```
  - Catalog
    - Schema
      - Table
  ```

  We recommend using `platform_instance` for differentiating across metastores.

  If stateful ingestion is enabled, running ingestion with latest cli version will perform all required cleanup. Otherwise, we recommend soft deleting all databricks data via the DataHub CLI:
  `datahub delete --platform databricks --soft` and then reingesting with latest cli version.

- #9601 - The Unity Catalog(UC) ingestion source config `include_hive_metastore` is now enabled by default. This requires config `warehouse_id` to be set. You can disable `include_hive_metastore` by setting it to `False` to avoid ingesting legacy hive metastore catalog in Databricks.
- #9904 - The default Redshift `table_lineage_mode` is now MIXED, instead of `STL_SCAN_BASED`. Improved lineage generation is also available by enabling `use_lineaege_v2`. This v2 implementation will become the default in a future release.

### Potential Downtime

### Deprecations

- Spark 2.x (including previous JDK8 build requirements)

### Other Notable Changes

## 0.12.1

### Breaking Changes

- #9244: The `redshift-legacy` and `redshift-legacy-usage` sources, which have been deprecated for >6 months, have been removed. The new `redshift` source is a superset of the functionality provided by those legacy sources.
- `database_alias` config is no longer supported in SQL sources namely - Redshift, MySQL, Oracle, Postgres, Trino, Presto-on-hive. The config will automatically be ignored if it's present in your recipe. It has been deprecated since v0.9.6.
- #9257: The Python SDK urn types are now autogenerated. The new classes are largely backwards compatible with the previous, manually written classes, but many older methods are now deprecated in favor of a more uniform interface. The only breaking change is that the signature for the director constructor e.g. `TagUrn("tag", ["tag_name"])` is no longer supported, and the simpler `TagUrn("tag_name")` should be used instead.
  The canonical place to import the urn classes from is `datahub.metadata.urns.*`. Other import paths, like `datahub.utilities.urns.corpuser_urn.CorpuserUrn` are retained for backwards compatibility, but are considered deprecated.
- #9286: The `DataHubRestEmitter.emit` method no longer returns anything. It previously returned a tuple of timestamps.
- #8951: A great expectations based profiler has been added for the Unity Catalog source.
  To use the old profiler, set `method: analyze` under the `profiling` section in your recipe.
  To use the new profiler, set `method: ge`. Profiling is disabled by default, so to enable it,
  one of these methods must be specified.

### Potential Downtime

### Deprecations

### Other Notable Changes

## 0.12.0

### Breaking Changes

- #8687 (datahub-helm #365 #353) - If Helm is used for installation and Neo4j is enabled, update the prerequisites Helm chart to version >=0.1.2 and adjust your value overrides in the `neo4j:` section according to the new structure.
- #9044 - GraphQL APIs for adding ownership now expect either an `ownershipTypeUrn` referencing a customer ownership type or a (deprecated) `type`. Where before adding an ownership without a concrete type was allowed, this is no longer the case. For simplicity you can use the `type` parameter which will get translated to a custom ownership type internally if one exists for the type being added.
- #9010 - In Redshift source's config `incremental_lineage` is set default to off.
- #8810 - Removed support for SQLAlchemy 1.3.x. Only SQLAlchemy 1.4.x is supported now.
- #8942 - Removed `urn:li:corpuser:datahub` owner for the `Measure`, `Dimension` and `Temporal` tags emitted
  by Looker and LookML source connectors.
- #8853 - The Airflow plugin no longer supports Airflow 2.0.x or Python 3.7. See the docs for more details.
- #8853 - Introduced the Airflow plugin v2. If you're using Airflow 2.3+, the v2 plugin will be enabled by default, and so you'll need to switch your requirements to include `pip install 'acryl-datahub-airflow-plugin[plugin-v2]'`. To continue using the v1 plugin, set the `DATAHUB_AIRFLOW_PLUGIN_USE_V1_PLUGIN` environment variable to `true`.
- #8943 - The Unity Catalog ingestion source has a new option `include_metastore`, which will cause all urns to be changed when disabled.
  This is currently enabled by default to preserve compatibility, but will be disabled by default and then removed in the future.
  If stateful ingestion is enabled, simply setting `include_metastore: false` will perform all required cleanup.
  Otherwise, we recommend soft deleting all databricks data via the DataHub CLI:
  `datahub delete --platform databricks --soft` and then reingesting with `include_metastore: false`.
- #8846 - Changed enum values in resource filters used by policies. `RESOURCE_TYPE` became `TYPE` and `RESOURCE_URN` became `URN`.
  Any existing policies using these filters (i.e. defined for particular `urns` or `types` such as `dataset`) need to be upgraded
  manually, for example by retrieving their respective `dataHubPolicyInfo` aspect and changing part using filter i.e.

```yaml
   "resources": {
     "filter": {
       "criteria": [
         {
           "field": "RESOURCE_TYPE",
           "condition": "EQUALS",
           "values": [
             "dataset"
           ]
         }
       ]
     }
```

into

```yaml
   "resources": {
     "filter": {
       "criteria": [
         {
           "field": "TYPE",
           "condition": "EQUALS",
           "values": [
             "dataset"
           ]
         }
       ]
     }
```

for example, using `datahub put` command. Policies can be also removed and re-created via UI.

- #9077 - The BigQuery ingestion source by default sets `match_fully_qualified_names: true`.
  This means that any `dataset_pattern` or `schema_pattern` specified will be matched on the fully
  qualified dataset name, i.e. `<project_name>.<dataset_name>`. We attempt to support the old
  pattern format by prepending `.*\\.` to dataset patterns lacking a period, so in most cases this
  should not cause any issues. However, if you have a complex dataset pattern, we recommend you
  manually convert it to the fully qualified format to avoid any potential issues.
- #9110 - The Unity Catalog source will now generate urns based on `env` properly. If you have
  been setting `env` in your recipe to something besides `PROD`, we will now generate urns
  with that new env variable, invalidating your existing urns.

### Potential Downtime

### Deprecations

### Other Notable Changes

- Session token configuration has changed, all previously created session tokens will be invalid and users will be prompted to log in. Expiration time has also been shortened which may result in more login prompts with the default settings.
  There should be no other interruption due to this change.

## 0.11.0

### Breaking Changes

### Potential Downtime

- #8611 Search improvements requires reindexing indices. A `system-update` job will run which will set indices to read-only and create a backup/clone of each index. During the reindexing new components will be prevented from start-up until the reindex completes. The logs of this job will indicate a % complete per index. Depending on index sizes and infrastructure this process can take 5 minutes to hours however as a rough estimate 1 hour for every 2.3 million entities.

### Deprecations

- #8525: In LDAP ingestor, the `manager_pagination_enabled` changed to general `pagination_enabled`
- MAE Events are no longer produced. MAE events have been deprecated for over a year.

### Other Notable Changes

- In this release we now enable you to create and delete pinned announcements on your DataHub homepage! If you have the “Manage Home Page Posts” platform privilege you’ll see a new section in settings called “Home Page Posts” where you can create and delete text posts and link posts that your users see on the home page.
- The new search and browse experience, which was first made available in the previous release behind a feature flag, is now on by default. Check out our release notes for v0.10.5 to get more information and documentation on this new Browse experience.
- In addition to the ranking changes mentioned above, this release includes changes to the highlighting of search entities to understand why they match your query. You can also sort your results alphabetically or by last updated times, in addition to relevance. In this release, we suggest a correction if your query has a typo in it.
- #8300: Clickhouse source now inherited from TwoTierSQLAlchemy. In old way we have platform_instance -> container -> co
  container db (None) -> container schema and now we have platform_instance -> container database.
- #8300: Added `uri_opts` argument; now we can add any options for clickhouse client.
- #8659: BigQuery ingestion no longer creates DataPlatformInstance aspects by default.
  This will only affect users that were depending on this aspect for custom functionality,
  and can be enabled via the `include_data_platform_instance` config option.
- OpenAPI entity and aspect endpoints expanded to improve developer experience when using this API with additional aspects to be added in the near future.
- The CLI now supports recursive deletes.
- Batching of default aspects on initial ingestion (SQL)
- Improvements to multi-threading. Ingestion recipes, if previously reduced to 1 thread, can be restored to the 15 thread default.
- Gradle 7 upgrade moderately improves build speed
- DataHub Ingestion slim images reduced in size by 2GB+
- Glue Schema Registry fixed

## 0.10.5

### Breaking Changes

- #8201: Python SDK: In the DataFlow class, the `cluster` argument is deprecated in favor of `env`.
- #8263: Okta source config option `okta_profile_to_username_attr` default changed from `login` to `email`.
  This determines which Okta profile attribute is used for the corresponding DataHub user
  and thus may change what DataHub users are generated by the Okta source. And in a follow up `okta_profile_to_username_regex` has been set to `.*` which taken together with previous change brings the defaults in line with OIDC.
- #8331: For all sql-based sources that support profiling, you can no longer specify
  `profile_table_level_only` together with `include_field_xyz` config options to ingest
  certain column-level metrics. Instead, set `profile_table_level_only` to `false` and
  individually enable / disable desired field metrics.
- #8451: The `bigquery-beta` and `snowflake-beta` source aliases have been dropped. Use `bigquery` and `snowflake` as the source type instead.
- #8472: Ingestion runs created with Pipeline.create will show up in the DataHub ingestion tab as CLI-based runs. To revert to the previous behavior of not showing these runs in DataHub, pass `no_default_report=True`.
- #8513: `snowflake` connector will use user's `email` attribute as is in urn. To revert to previous behavior disable `email_as_user_identifier` in recipe.

### Potential Downtime

- BrowsePathsV2 upgrade will now be handled by the `system-update` job in non-blocking mode. This process generates data needed for the new search
  and browse feature. This process must complete before enabling the new search and browse UI and while upgrading entities will be missing from the UI.
  If not using the new search and browse UI, there will be no impact and the update will complete in the background.

### Deprecations

- #8198: In the Python SDK, the `PlatformKey` class has been renamed to `ContainerKey`.

### Other Notable Changes

0.10.5 introduces the new Unified Search & Browse experience and is disabled by default. You can control whether or not you want to see just the new search filtering experience, the new search and browse experience together, or keep the existing search and browse experiences by toggling the two environment variable feature flags `SHOW_SEARCH_FILTERS_V2` and `SHOW_BROWSE_V2` in your GMS container.

**Upgrade Considerations:**

- With the release of Browse V2, we have created a job to run in GMS that will backfill your existing data with new `browsePathsV2` aspects. This job loops over entity types that need a `browsePathsV2` aspect (Dataset, Dashboard, Chart, DataJob, DataFlow, MLModel, MLModelGroup, MLFeatureTable, and MLFeature) and generates one for them. For entities that may have Container parents (Datasets and Dashboards) we will try to fetch their parent containers in order to generate this new aspect. For those deployments with large amounts of data, consider whether running this upgrade job makes sense as it may be a heavy operation and take some time to complete. If you wish to skip this job, simply set the `BACKFILL_BROWSE_PATHS_V2` environment variable flag to `false` in your GMS container. Without this backfill job, though, you will need to rely on the newest CLI of ingestion to create these `browsePathsV2` aspects when running ingestion otherwise your browse sidebar will be out-of-sync.
- Since the new browse experience replaces the old, consider whether having the `SHOW_BROWSE_V2` environment variable feature flag on is the right decision for your organization. If you’re creating custom browse paths with the `browsePaths` aspect, you can continue to do the same with the new experience, however you will have to generate `browsePathsV2` aspects instead which are documented [here](https://docs.datahub.com/docs/browsev2/browse-paths-v2/).

## 0.10.4

### Breaking Changes

### Potential Downtime

### Deprecations

- #8045: With the introduction of custom ownership types, the `Owner` aspect has been updated where the `type` field is deprecated in favor of a new field `typeUrn`. This latter field is an urn reference to the new OwnershipType entity. GraphQL endpoints have been updated to use the new field. For pre-existing ownership aspect records, DataHub now has logic to map the old field to the new field.

### Other notable Changes

- #8191: Updates GMS's health check endpoint to account for its dependency on external components. Notably, at this time, elasticsearch. This means that DataHub operators can now use GMS health status more reliably.

## 0.10.3

### Breaking Changes

- #7900: The `catalog_pattern` and `schema_pattern` options of the Unity Catalog source now match against the fully qualified name of the catalog/schema instead of just the name. Unless you're using regex `^` in your patterns, this should not affect you.
- #7942: Renaming the `containerPath` aspect to `browsePathsV2`. This means any data with the aspect name `containerPath` will be invalid. We had not exposed this in the UI or used it anywhere, but it was a model we recently merged to open up other work. This should not affect many people if anyone at all unless you were manually creating `containerPath` data through ingestion on your instance.
- #8068: In the `datahub delete` CLI, if an `--entity-type` filter is not specified, we automatically delete across all entity types. The previous behavior was to use a default entity type of dataset.
- #8068: In the `datahub delete` CLI, the `--start-time` and `--end-time` parameters are not required for timeseries aspect hard deletes. To recover the previous behavior of deleting all data, use `--start-time min --end-time max`.

### Potential Downtime

### Deprecations

- The signature of `Source.get_workunits()` is changed from `Iterable[WorkUnit]` to the more restrictive `Iterable[MetadataWorkUnit]`.
- Legacy usage creation via the `UsageAggregation` aspect, `/usageStats?action=batchIngest` GMS endpoint, and `UsageStatsWorkUnit` metadata-ingestion class are all deprecated.

### Other notable Changes

## 0.10.2

### Breaking Changes

- #7016 Add `add_database_name_to_urn` flag to Oracle source which ensure that Dataset urns have the DB name as a prefix to prevent collision (.e.g. {database}.{schema}.{table}). ONLY breaking if you set this flag to true, otherwise behavior remains the same.
- The Airflow plugin no longer includes the DataHub Kafka emitter by default. Use `pip install acryl-datahub-airflow-plugin[datahub-kafka]` for Kafka support.
- The Airflow lineage backend no longer includes the DataHub Kafka emitter by default. Use `pip install acryl-datahub[airflow,datahub-kafka]` for Kafka support.
- Java SDK PatchBuilders have been modified in a backwards incompatible way to align more with the Python SDK and support more use cases. Any application utilizing the Java SDK for patch building may be affected on upgrading this dependency.

### Deprecations

- The docker image and script for updating from Elasticsearch 6 to 7 is no longer being maintained and will be removed from the `/contrib` section of
  the repository. Please refer to older releases if needed.

## 0.10.0

### Breaking Changes

- #7103 This should only impact users who have configured explicit non-default names for DataHub's Kafka topics. The environment variables used to configure Kafka topics for DataHub used in the `kafka-setup` docker image have been updated to be in-line with other DataHub components, for more info see our docs on [Configuring Kafka in DataHub
  ](https://docs.datahub.com/docs/how/kafka-config). They have been suffixed with `_TOPIC` where as now the correct suffix is `_TOPIC_NAME`. This change should not affect any user who is using default Kafka names.
- #6906 The Redshift source has been reworked and now also includes usage capabilities. The old Redshift source was renamed to `redshift-legacy`. The `redshift-usage` source has also been renamed to `redshift-usage-legacy` will be removed in the future.

### Potential Downtime

- #6894 Search improvements requires reindexing indices. A `system-update` job will run which will set indices to read-only and create a backup/clone of each index. During the reindexing new components will be prevented from start-up until the reindex completes. The logs of this job will indicate a % complete per index. Depending on index sizes and infrastructure this process can take 5 minutes to hours however as a rough estimate 1 hour for every 2.3 million entities.

#### Helm Notes

Helm without `--atomic`: The default timeout for an upgrade command is 5 minutes. If the reindex takes longer (depending on data size) it will continue to run in the background even though helm will report a failure. Allow this job to finish and then re-run the helm upgrade command.

Helm with `--atomic`: In general, it is recommended to not use the `--atomic` setting for this particular upgrade since the system update job will be terminated before completion. If `--atomic` is preferred, then increase the timeout using the `--timeout` flag to account for the reindexing time (see note above for estimating this value).

### Deprecations

## 0.9.6

### Breaking Changes

- #6742 The metadata file sink's output format no longer contains nested JSON strings for MCP aspects, but instead unpacks the stringified JSON into a real JSON object. The previous sink behavior can be recovered using the `legacy_nested_json_string` option. The file source is backwards compatible and supports both formats.
- #6901 The `env` and `database_alias` fields have been marked deprecated across all sources. We recommend using `platform_instance` where possible instead.

### Potential Downtime

### Deprecations

- #6851 - Sources bigquery-legacy and bigquery-usage-legacy have been removed

### Other notable Changes

- If anyone faces issues with login please clear your cookies. Some security updates are part of this release. That may cause login issues until cookies are cleared.

## 0.9.4 / 0.9.5

### Breaking Changes

- #6243 apache-ranger authorizer is no longer the core part of DataHub GMS, and it is shifted as plugin. Please refer updated documentation [Configuring Authorization with Apache Ranger](./configuring-authorization-with-apache-ranger.md#configuring-your-datahub-deployment) for configuring `apache-ranger-plugin` in DataHub GMS.
- #6243 apache-ranger authorizer as plugin is not supported in DataHub Kubernetes deployment.
- #6243 Authentication and Authorization plugins configuration are removed from [application.yaml](../../metadata-service/configuration/src/main/resources/application.yaml). Refer documentation [Migration Of Plugins From application.yaml](../plugins.md#migration-of-plugins-from-applicationyml) for migrating any existing custom plugins.
- `datahub check graph-consistency` command has been removed. It was a beta API that we had considered but decided there are better solutions for this. So removing this.
- `graphql_url` option of `powerbi-report-server` source deprecated as the options is not used.
- #6789 BigQuery ingestion: If `enable_legacy_sharded_table_support` is set to False, sharded table names will be suffixed with \_yyyymmdd to make sure they don't clash with non-sharded tables. This means if stateful ingestion is enabled then old sharded tables will be recreated with a new id and attached tags/glossary terms/etc will need to be added again. _This behavior is not enabled by default yet, but will be enabled by default in a future release._

### Potential Downtime

### Deprecations

### Other notable Changes

- #6611 - Snowflake `schema_pattern` now accepts pattern for fully qualified schema name in format `<catalog_name>.<schema_name>` by setting config `match_fully_qualified_names : True`. Current default `match_fully_qualified_names: False` is only to maintain backward compatibility. The config option `match_fully_qualified_names` will be deprecated in future and the default behavior will assume `match_fully_qualified_names: True`."
- #6636 - Sources `snowflake-legacy` and `snowflake-usage-legacy` have been removed.

## 0.9.3

### Breaking Changes

- The beta `datahub check graph-consistency` command has been removed.

### Potential Downtime

### Deprecations

- PowerBI source: `workspace_id_pattern` is introduced in place of `workspace_id`. `workspace_id` is now deprecated and set for removal in a future version.

### Other notable Changes

## 0.9.2

- LookML source will only emit views that are reachable from explores while scanning your git repo. Previous behavior can be achieved by setting `emit_reachable_views_only` to False.
- LookML source will always lowercase urns for lineage edges from views to upstream tables. There is no fallback provided to previous behavior because it was inconsistent in application of lower-casing earlier.
- dbt config `node_type_pattern` which was previously deprecated has been removed. Use `entities_enabled` instead to control whether to emit metadata for sources, models, seeds, tests, etc.
- The dbt source will always lowercase urns for lineage edges to the underlying data platform.
- The DataHub Airflow lineage backend and plugin no longer support Airflow 1.x. You can still run DataHub ingestion in Airflow 1.x using the [PythonVirtualenvOperator](https://airflow.apache.org/docs/apache-airflow/1.10.15/_api/airflow/operators/python_operator/index.html?highlight=pythonvirtualenvoperator#airflow.operators.python_operator.PythonVirtualenvOperator).

### Breaking Changes

- #6570 `snowflake` connector now populates created and last modified timestamps for snowflake datasets and containers. This version of snowflake connector will not work with **datahub-gms** version older than `v0.9.3`

### Potential Downtime

### Deprecations

### Other notable Changes

## 0.9.1

### Breaking Changes

- We have promoted `bigquery-beta` to `bigquery`. If you are using `bigquery-beta` then change your recipes to use the type `bigquery`.

### Potential Downtime

### Deprecations

### Other notable Changes

## 0.9.0

### Breaking Changes

- Java version 11 or greater is required.
- For any of the GraphQL search queries, the input no longer supports value but instead now accepts a list of values. These values represent an OR relationship where the field value must match any of the values.

### Potential Downtime

### Deprecations

### Other notable Changes

## `v0.8.45`

### Breaking Changes

- The `getNativeUserInviteToken` and `createNativeUserInviteToken` GraphQL endpoints have been renamed to
  `getInviteToken` and `createInviteToken` respectively. Additionally, both now accept an optional `roleUrn` parameter.
  Both endpoints also now require the `MANAGE_POLICIES` privilege to execute, rather than `MANAGE_USER_CREDENTIALS`
  privilege.
- One of the default policies shipped with DataHub (`urn:li:dataHubPolicy:7`, or `All Users - All Platform Privileges`)
  has been edited to no longer include `MANAGE_POLICIES`. Its name has consequently been changed to
  `All Users - All Platform Privileges (EXCEPT MANAGE POLICIES)`. This change was made to prevent all users from
  effectively acting as superusers by default.

### Potential Downtime

### Deprecations

### Other notable Changes

## `v0.8.44`

### Breaking Changes

- Browse Paths have been upgraded to a new format to align more closely with the intention of the feature.
  Learn more about the changes, including steps on upgrading, here: <https://docs.datahub.com/docs/advanced/browse-paths-upgrade>
- The dbt ingestion source's `disable_dbt_node_creation` and `load_schema` options have been removed. They were no longer necessary due to the recently added sibling entities functionality.
- The `snowflake` source now uses newer faster implementation (earlier `snowflake-beta`). Config properties `provision_role` and `check_role_grants` are not supported. Older `snowflake` and `snowflake-usage` are available as `snowflake-legacy` and `snowflake-usage-legacy` sources respectively.

### Potential Downtime

- [Helm] If you're using Helm, please ensure that your version of the `datahub-actions` container is bumped to `v0.0.7` or `head`.
  This version contains changes to support running ingestion in debug mode. Previous versions are not compatible with this release.
  Upgrading to helm chart version `0.2.103` will ensure that you have the compatible versions by default.

### Deprecations

### Other notable Changes

## `v0.8.42`

### Breaking Changes

- Python 3.6 is no longer supported for metadata ingestion
- #5451 `GMS_HOST` and `GMS_PORT` environment variables deprecated in `v0.8.39` have been removed. Use `DATAHUB_GMS_HOST` and `DATAHUB_GMS_PORT` instead.
- #5478 DataHub CLI `delete` command when used with `--hard` option will delete soft-deleted entities which match the other filters given.
- #5471 Looker now populates `userEmail` in dashboard user usage stats. This version of looker connector will not work with older version of **datahub-gms** if you have `extract_usage_history` looker config enabled.
- #5529 - `ANALYTICS_ENABLED` environment variable in **datahub-gms** is now deprecated. Use `DATAHUB_ANALYTICS_ENABLED` instead.
- #5485 `--include-removed` option was removed from delete CLI

### Potential Downtime

### Deprecations

### Other notable Changes

## `v0.8.41`

### Breaking Changes

- The `should_overwrite` flag in `csv-enricher` has been replaced with `write_semantics` to match the format used for other sources. See the [documentation](https://docs.datahub.com/docs/generated/ingestion/sources/csv-enricher/) for more details
- Closing an authorization hole in creating tags adding a Platform Privilege called `Create Tags` for creating tags. This is assigned to `datahub` root user, along
  with default All Users policy. Notice: You may need to add this privilege (or `Manage Tags`) to existing users that need the ability to create tags on the platform.
- #5329 Below profiling config parameters are now supported in `BigQuery`:

  - profiling.profile_if_updated_since_days (default=1)
  - profiling.profile_table_size_limit (default=1GB)
  - profiling.profile_table_row_limit (default=50000)

  Set above parameters to `null` if you want older behaviour.

### Potential Downtime

### Deprecations

### Other notable Changes

## `v0.8.40`

### Breaking Changes

- #5240 `lineage_client_project_id` in `bigquery` source is removed. Use `storage_project_id` instead.

### Potential Downtime

### Deprecations

### Other notable Changes

## `v0.8.39`

### Breaking Changes

- Refactored the `health` field of the `Dataset` GraphQL Type to be of type **list of HealthStatus** (was type **HealthStatus**). See [this PR](https://github.com/datahub-project/datahub/pull/5222/files) for more details.

### Potential Downtime

### Deprecations

- #4875 Lookml view file contents will no longer be populated in custom_properties, instead view definitions will be always available in the View Definitions tab.
- #5208 `GMS_HOST` and `GMS_PORT` environment variables being set in various containers are deprecated in favour of `DATAHUB_GMS_HOST` and `DATAHUB_GMS_PORT`.
- `KAFKA_TOPIC_NAME` environment variable in **datahub-mae-consumer** and **datahub-gms** is now deprecated. Use `METADATA_AUDIT_EVENT_NAME` instead.
- `KAFKA_MCE_TOPIC_NAME` environment variable in **datahub-mce-consumer** and **datahub-gms** is now deprecated. Use `METADATA_CHANGE_EVENT_NAME` instead.
- `KAFKA_FMCE_TOPIC_NAME` environment variable in **datahub-mce-consumer** and **datahub-gms** is now deprecated. Use `FAILED_METADATA_CHANGE_EVENT_NAME` instead.

### Other notable Changes

- #5132 Profile tables in `snowflake` source only if they have been updated since configured (default: `1`) number of day(s). Update the config `profiling.profile_if_updated_since_days` as per your profiling schedule or set it to `None` if you want older behaviour.

## `v0.8.38`

### Breaking Changes

### Potential Downtime

### Deprecations

### Other notable Changes

- Create & Revoke Access Tokens via the UI
- Create and Manage new users via the UI
- Improvements to Business Glossary UI
- FIX - Do not require reindexing to migrate to using the UI business glossary

## `v0.8.36`

### Breaking Changes

- In this release we introduce a brand new Business Glossary experience. With this new experience comes some new ways of indexing data in order to make viewing and traversing the different levels of your Glossary possible. Therefore, you will have to [restore your indices](https://docs.datahub.com/docs/how/restore-indices/) in order for the new Glossary experience to work for users that already have existing Glossaries. If this is your first time using DataHub Glossaries, you're all set!

### Potential Downtime

### Deprecations

### Other notable Changes

- #4961 Dropped profiling is not reported by default as that caused a lot of spurious logging in some cases. Set `profiling.report_dropped_profiles` to `True` if you want older behaviour.

## `v0.8.35`

### Breaking Changes

### Potential Downtime

### Deprecations

- #4875 Lookml view file contents will no longer be populated in custom_properties, instead view definitions will be always available in the View Definitions tab.

### Other notable Changes

## `v0.8.34`

### Breaking Changes

- #4644 Remove `database` option from `snowflake` source which was deprecated since `v0.8.5`
- #4595 Rename confusing config `report_upstream_lineage` to `upstream_lineage_in_report` in `snowflake` connector which was added in `0.8.32`

### Potential Downtime

### Deprecations

- #4644 `host_port` option of `snowflake` and `snowflake-usage` sources deprecated as the name was confusing. Use `account_id` option instead.

### Other notable Changes

- #4760 `check_role_grants` option was added in `snowflake` to disable checking roles in `snowflake` as some people were reporting long run times when checking roles.
