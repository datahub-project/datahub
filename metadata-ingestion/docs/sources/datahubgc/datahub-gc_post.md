### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Index Cleanup

Manages Elasticsearch indices in DataHub, particularly focusing on time-series data.

##### Configuration

```yaml
source:
  type: datahub-gc
  config:
    truncate_indices: true
    truncate_index_older_than_days: 30
    truncation_watch_until: 10000
    truncation_sleep_between_seconds: 30
```

##### Features

- Truncates old Elasticsearch indices for the following timeseries aspects:
  - DatasetOperations
  - DatasetUsageStatistics
  - ChartUsageStatistics
  - DashboardUsageStatistics
  - QueryUsageStatistics
  - Timeseries Aspects
- Monitors truncation progress
- Implements safe deletion with monitoring thresholds
- Supports gradual truncation with sleep intervals

#### Expired Token Cleanup

Manages access tokens in DataHub to maintain security and prevent token accumulation.

##### Configuration

```yaml
source:
  type: datahub-gc
  config:
    cleanup_expired_tokens: true
```

##### Features

- Automatically identifies and revokes expired access tokens
- Processes tokens in batches for efficiency
- Maintains system security by removing outdated credentials
- Reports number of tokens revoked
- Uses GraphQL API for token management

#### Data Process Cleanup

Manages the lifecycle of data processes, jobs, and their instances (DPIs) within DataHub.

##### Features

- Cleans up Data Process Instances (DPIs) based on age and count
- Can remove empty DataJobs and DataFlows
- Supports both soft and hard deletion
- Uses parallel processing for efficient cleanup
- Maintains configurable retention policies

##### Configuration

```yaml
source:
  type: datahub-gc
  config:
    dataprocess_cleanup:
      enabled: true
      retention_days: 10
      keep_last_n: 5
      delete_empty_data_jobs: false
      delete_empty_data_flows: false
      hard_delete_entities: false
      batch_size: 500
      max_workers: 10
      delay: 0.25
```

##### Limitations

- Maximum 9000 DPIs per job for performance

#### Execution Request Cleanup

Manages DataHub execution request records to prevent accumulation of historical execution data.

##### Features

- Maintains execution history per ingestion source
- Preserves minimum number of recent requests
- Removes old requests beyond retention period
- Special handling for running/pending requests
- Automatic cleanup of corrupted records

##### Configuration

```yaml
source:
  type: datahub-gc
  config:
    execution_request_cleanup:
      enabled: true
      keep_history_min_count: 10
      keep_history_max_count: 1000
      keep_history_max_days: 30
      batch_read_size: 100
      runtime_limit_seconds: 3600
      max_read_errors: 10
```

#### Query Cleanup

Soft-deletes old `SYSTEM` queries so stale query entities don't accumulate as orphans in Elasticsearch and primary storage. This is the soft-delete first pass; the Soft-Deleted Entities Cleanup pass below completes the hard delete on a later run.

##### Features

- Selects `SYSTEM` queries whose `lastModifiedAt` is older than `retention_days` using server-side search filters (no per-query reference lookup)
- Never touches `MANUAL` queries
- Soft-deletes matched queries rather than hard-deleting them directly
- Soft deletes are emitted as status workunits and batched/written by the sink
- Bounded by `limit_entities_delete` (approximate cap on queries deleted per run) and `runtime_limit_seconds`

##### Configuration

```yaml
source:
  type: datahub-gc
  config:
    query_cleanup:
      enabled: true # Enabled by default
      retention_days: 180 # Age cutoff on lastModifiedAt (~6 months, conservative default)
      batch_size: 500
      limit_entities_delete: 25000
      runtime_limit_seconds: 7200
```

Set `retention_days` to at least your largest connector ingestion window: a live query's `lastModifiedAt` is refreshed on every re-observation, so only queries that have aged out of every ingestion window can cross the cutoff. This is a distinct clock from `soft_deleted_entities_cleanup.retention_days` (which measures time since soft-deletion).

#### Soft-Deleted Entities Cleanup

Manages the permanent removal of soft-deleted entities after a retention period.

##### Features

- Permanently removes soft-deleted entities after retention period
- Handles entity references cleanup
- Special handling for query entities
- Supports filtering by entity type, platform, or environment
- Concurrent processing with safety limits

##### Required Privileges

Hard deletion is performed through the GMS delete API, so the user or access token running the
`datahub-gc` source must hold the `Delete Entity` (`DELETE_ENTITY`) metadata privilege on the
entities being cleaned up. Without it, GMS rejects each delete with `HTTP 403` and the run reports
`Failed to delete entity` for every affected URN with a `User is unauthorized to delete entity`
message. Deletes that fail are reported per entity and do not stop the remaining cleanup.

##### Configuration

```yaml
source:
  type: datahub-gc
  config:
    soft_deleted_entities_cleanup:
      enabled: true
      retention_days: 10
      batch_size: 500
      max_workers: 10
      delay: 0.25
      entity_types: null # Optional list of entity types to clean
      platform: null # Optional platform filter
      env: null # Optional environment filter
      query: null # Optional custom query filter
      limit_entities_delete: 25000
      futures_max_at_time: 1000
      runtime_limit_seconds: 7200
```

##### Performance Considerations

- Concurrent processing using thread pools
- Configurable batch sizes for optimal performance
- Rate limiting through configurable delays
- Maximum limits on concurrent operations

#### Platform Instance Claims Cleanup

Takes deleted ingestion sources off the [platform instance](../../../../docs/platform-instances.md) claims they made. A recipe deleted without a last run never releases its claims. A disagreement it had with another recipe on a server's instance then never ends, and a server whose recipes never agreed stays unresolved.

##### Features

- Checks every pipeline on a claim that is named after an ingestion source. That is the default for a recipe run from the UI, unless the recipe sets its own `pipeline_name`.
- Releases a source that no longer exists. When it was the last one holding a claim and the recipes that disagreed with it agree with each other, the claim becomes theirs. A source that cannot be looked up is left alone, and if DataHub reports a claim it has just listed as missing, nothing is released that run.
- Reports the claims whose recipes still disagree, and the pipelines on them that are not ingestion sources. DataHub cannot tell whether such a recipe was deleted or has not run yet, so release it with `datahub platform-instance release` if it is gone.
- Supports `dry_run`: DataHub reports what it would release, deciding as it would for a real run, and changes nothing.
- Needs the **Manage Metadata Ingestion** privilege to release, and READ on every `dataPlatformConnection`. With narrower READ, the claims it cannot read are left as they are and the run warns.
- Runs only when the GC recipe's CLI version includes this step; an older version skips it.

##### Configuration

```yaml
source:
  type: datahub-gc
  config:
    platform_instance_claims_cleanup:
      enabled: true
```

#### Reporting

Each cleanup task maintains detailed reports including:

- Number of entities processed
- Number of entities removed
- Errors encountered
- Sample of affected entities
- Runtime statistics
- Task-specific metrics

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
