
# Monitoring DataHub

## Overview

Monitoring DataHub's system components is essential for maintaining operational excellence, troubleshooting performance issues,
and ensuring system reliability. This comprehensive guide covers how to implement observability in DataHub through tracing and metrics,
and how to extract valuable insights from your running instances.

## Why Monitor DataHub?

Effective monitoring enables you to:

- Identify Performance Bottlenecks: Pinpoint slow queries or API endpoints
- Debug Issues Faster: Trace requests across distributed components to locate failures
- Meet SLAs: Track and alert on key performance indicators

## Observability Components

DataHub's observability strategy consists of two complementary approaches:

1. Metrics Collection

   **Purpose:** Aggregate statistical data about system behavior over time
   **Technology:** Transitioning from DropWizard/JMX to Micrometer

   **Current State:** DropWizard metrics exposed via JMX, collected by Prometheus
   **Future Direction:** Native Micrometer integration for Spring-based metrics
   **Compatibility:** Prometheus-compatible format with support for other metrics backends

   Key Metrics Categories:

   - Performance Metrics: Request latency, throughput, error rates
   - Resource Metrics: CPU, memory utilization
   - Application Metrics: Cache hit rates, queue depths, processing times
   - Business Metrics: Entity counts, ingestion rates, search performance

### GMS HTTP service rate limiting metrics

When [GMS HTTP service rate limiting](../deploy/gms-rate-limiting.md) is active (`capacity.enabled` and/or `endpoint.enabled`), scrape `gms.rate_limit.requests`, `gms.rate_limit.adaptive.limit`, and `gms.rate_limit.endpoint.remaining` to alert on sustained denials or exhausted auth-path buckets. Adaptive capacity metrics are tagged by `rule_id` — each tag is an independent in-flight pool; sum inflight across rules to estimate total pod load. Use `GET /openapi/v1/rate-limits/status` for live per-pod state (`capacityEnabled`, `endpointEnabled`, per-rule adaptive/endpoint maps) during incidents.

These metrics are **not** MCP ingestion throttle or Kafka lag backpressure — for pipeline-side 429s and consumer lag, use MCP throttle settings (`MCP_*` env vars) and `/openapi/operations/throttle/*` instead.

### GMS client write metrics

GMS counts accepted metadata writes by the client that sent them, so you can see which client types and versions write to your instance, and which actors still use custom code or old clients. A write is counted once GMS has answered it with a status below 400; requests rejected by authorization or validation, and server errors, are not counted. Tracking is on by default and never rejects a request.

**Metric:** `gms.client_writes` (counter; `gms_client_writes_total` in Prometheus). Tags:

| Tag              | Values                                                                                                                                                                                                                     |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `client`         | `python`, `java`, `browser`, `unknown` (custom code or an HTTP library without DataHub client headers)                                                                                                                     |
| `client_mode`    | `ingestion`, `cli`, `sdk`, `other`, `none`                                                                                                                                                                                 |
| `client_version` | The client version reduced to its numeric part (`1.9.0rc1` becomes `1.9.0`), `none`, `unparseable` (including Python clients installed in develop mode), or `other` once a pod has seen `maxVersionTags` distinct versions |
| `api`            | `restli`, `openapi`, `graphql`                                                                                                                                                                                             |
| `system_actor`   | `true` when the actor is the DataHub system principal, else `false`                                                                                                                                                        |

The metric has no actor tag. Per-actor totals go to the GMS log instead (see below).

**What counts as a write:**

- Rest.li: `/aspects` actions `ingestProposal` and `ingestProposalBatch`; `/entities` actions `ingest`, `batchIngest`, `delete`, `deleteAll` and `deleteReferences`; `/usageStats` action `batchIngest`; `/platform` action `producePlatformEvent`; `DELETE /relationships`
- OpenAPI: `POST`, `PUT`, `PATCH` and `DELETE` on the entity APIs (`/openapi/v2/entity`, `/openapi/v3/entity`, `/openapi/entities/v1`, `/openapi/v2/platform/entities/v1`) and `/openapi/v3/logical`, except `batchGet` and `scroll` reads; OpenLineage `POST /openapi/openlineage/api/v1/lineage`
- GraphQL: mutations sent by the Python client (SDK, CLI or ingestion) that return no errors

Out of scope: GraphQL mutations from the UI and other GraphQL clients, the Iceberg catalog API, and admin operations (`setWritable`, `applyRetention`, `restoreIndices`, `truncateTimeseriesAspect`, ingestion run rollback).

**Per-actor summary log.** Once per summary interval, and once at shutdown, each GMS pod logs one INFO line per actor, client, mode, version and API combination seen since the last summary, with the first User-Agent seen for that combination:

```text
client_write_summary actor=urn:li:corpuser:svc_example client=unknown client_version=none client_mode=none api=openapi count=1520 window_seconds=3600 user_agent="python-requests/2.32.3"
```

| Field                                            | Meaning                                                                                   |
| ------------------------------------------------ | ----------------------------------------------------------------------------------------- |
| `actor`                                          | Actor URN, or `anonymous` when the request had no authenticated actor                     |
| `client`, `client_version`, `client_mode`, `api` | Same values as the metric tags, except that `client_version` is never folded into `other` |
| `count`                                          | Accepted writes in the window                                                             |
| `window_seconds`                                 | Length of the window the count covers                                                     |
| `user_agent`                                     | A sample User-Agent, limited to printable ASCII and 160 characters                        |

When more than `maxTrackedKeys` combinations are seen in one window, writes for the extra combinations are still counted in the metric, and the summary reports them in one line:

```text
client_write_summary untracked=42 window_seconds=3600 max_tracked_keys=5000
```

**Configuration** (`ingestion.clientWriteTracking` in `application.yaml`):

| Property                 | Environment variable                                       | Default | Meaning                                                                         |
| ------------------------ | ---------------------------------------------------------- | ------- | ------------------------------------------------------------------------------- |
| `enabled`                | `INGESTION_CLIENT_WRITE_TRACKING_ENABLED`                  | `true`  | Turns the metric and the summary on or off                                      |
| `summaryIntervalSeconds` | `INGESTION_CLIENT_WRITE_TRACKING_SUMMARY_INTERVAL_SECONDS` | `3600`  | How often the summary is logged; `0` or less turns the summary off              |
| `maxTrackedKeys`         | `INGESTION_CLIENT_WRITE_TRACKING_MAX_TRACKED_KEYS`         | `5000`  | Combinations held per summary window; `0` or less turns the summary off         |
| `maxVersionTags`         | `INGESTION_CLIENT_WRITE_TRACKING_MAX_VERSION_TAGS`         | `20`    | Distinct `client_version` tag values per pod; later versions are tagged `other` |

GMS logs the effective settings at startup in a line that starts with `Client write tracking:`.

2. Distributed Tracing

   **Purpose:** Track individual requests as they flow through multiple services and components
   **Technology:** OpenTelemetry-based instrumentation

   - Provides end-to-end visibility of request lifecycles
   - Automatically instruments popular libraries (Kafka, JDBC, Elasticsearch)
   - Supports multiple backend systems (Jaeger, Zipkin, etc.)
   - Enables custom span creation with minimal code changes

   Key Benefits:

   - Visualize request flow across microservices
   - Identify latency hotspots
   - Understand service dependencies
   - Debug complex distributed transactions

## GraphQL Instrumentation (Micrometer)

### Overview

DataHub provides comprehensive instrumentation for its GraphQL API through Micrometer metrics, enabling detailed performance
monitoring and debugging capabilities. The instrumentation system offers flexible configuration options to balance between
observability depth and performance overhead.

### Why Path-Level GraphQL Instrumentation Matters

Traditional GraphQL monitoring only tells you "the search query is slow" but not **why**. Without path-level instrumentation,
you're blind to which specific fields are causing performance bottlenecks in complex nested queries.

### Real-World Example

Consider this GraphQL query:

```graphql
query getSearchResults {
  search(input: { query: "sales data" }) {
    searchResults {
      entity {
        ... on Dataset {
          name
          owner {
            # Path: /search/searchResults/entity/owner
            corpUser {
              displayName
            }
          }
          lineage {
            # Path: /search/searchResults/entity/lineage
            upstreamCount
            downstreamCount
            upstreamEntities {
              urn
              name
            }
          }
          schemaMetadata {
            # Path: /search/searchResults/entity/schemaMetadata
            fields {
              fieldPath
              description
            }
          }
        }
      }
    }
  }
}
```

### What Path-Level Instrumentation Reveals

With path-level metrics, you discover:

- `/search/searchResults/entity/owner` - 50ms (fast, well-cached)
- `/search/searchResults/entity/lineage` - 2500ms (SLOW! hitting graph database)
- `/search/searchResults/entity/schemaMetadata` - 150ms (acceptable)

**Without path metrics**: "Search query takes 3 seconds"  
**With path metrics**: "Lineage resolution is the bottleneck"

### Key Benefits

#### 1. **Surgical Optimization**

Instead of guessing, you know exactly which resolver needs optimization. Maybe lineage needs better caching or pagination.

#### 2. **Smart Query Patterns**

Identify expensive patterns like:

```yaml
# These paths consistently slow:
/*/lineage/upstreamEntities/*
/*/siblings/*/platform
# Action: Add field-level caching or lazy loading
```

#### 3. **Client-Specific Debugging**

Different clients request different fields. Path instrumentation shows:

- Web UI requests are slow (requesting everything)
- API integrations timeout (requesting deep lineage)

#### 4. **N+1 Query Detection**

Spot resolver patterns that indicate N+1 problems:

```
/users/0/permissions - 10ms
/users/1/permissions - 10ms
/users/2/permissions - 10ms
... (100 more times)
```

### Configuration Strategy

Start targeted to minimize overhead:

```yaml
# Focus on known slow operations
fieldLevelOperations: "searchAcrossEntities,getDataset"

# Target expensive resolver paths
fieldLevelPaths: "/**/lineage/**,/**/relationships/**,/**/privileges"
```

### Architecture

The GraphQL instrumentation is implemented through `GraphQLTimingInstrumentation`, which extends GraphQL Java's instrumentation framework. It provides:

- **Request-level metrics**: Overall query performance and error tracking
- **Field-level metrics**: Detailed timing for individual field resolvers
- **Smart filtering**: Configurable targeting of specific operations or field paths
- **Low overhead**: Minimal performance impact through efficient instrumentation

### Metrics Collected

#### Request-Level Metrics

**Metric: `graphql.request.duration`**

- **Type**: Timer with percentiles (p50, p95, p99)
- **Tags**:
  - `operation`: Operation name (e.g., "getSearchResultsForMultiple")
  - `operation.type`: Query, mutation, or subscription
  - `success`: true/false based on error presence
  - `field.filtering`: Filtering mode applied (DISABLED, ALL_FIELDS, BY_OPERATION, BY_PATH, BY_BOTH)
- **Use Case**: Monitor overall GraphQL performance, identify slow operations

**Metric: `graphql.request.errors`**

- **Type**: Counter
- **Tags**:
  - `operation`: Operation name
  - `operation.type`: Query, mutation, or subscription
- **Use Case**: Track error rates by operation

#### Field-Level Metrics

**Metric: `graphql.field.duration`**

- **Type**: Timer with percentiles (p50, p95, p99)
- **Tags**:
  - `parent.type`: GraphQL parent type (e.g., "Dataset", "User")
  - `field`: Field name being resolved
  - `operation`: Operation name context
  - `success`: true/false
  - `path`: Field path (optional, controlled by `fieldLevelPathEnabled`)
- **Use Case**: Identify slow field resolvers, optimize data fetching

**Metric: `graphql.field.errors`**

- **Type**: Counter
- **Tags**: Same as field duration (minus success tag)
- **Use Case**: Track field-specific error patterns

**Metric: `graphql.fields.instrumented`**

- **Type**: Counter
- **Tags**:
  - `operation`: Operation name
  - `filtering.mode`: Active filtering mode
- **Use Case**: Monitor instrumentation coverage and overhead

### Configuration Guide

#### Master Controls

```yaml
graphQL:
  metrics:
    # Master switch for all GraphQL metrics
    enabled: ${GRAPHQL_METRICS_ENABLED:true}

    # Enable field-level resolver metrics
    fieldLevelEnabled: ${GRAPHQL_METRICS_FIELD_LEVEL_ENABLED:false}
```

#### Selective Field Instrumentation

Field-level metrics can add significant overhead for complex queries. DataHub provides multiple strategies to control which fields are instrumented:

##### 1. **Operation-Based Filtering**

Target specific GraphQL operations known to be slow or critical:

```yaml
fieldLevelOperations: "getSearchResultsForMultiple,searchAcrossLineageStructure"
```

##### 2. **Path-Based Filtering**

Use path patterns to instrument specific parts of your schema:

```yaml
fieldLevelPaths: "/search/results/**,/user/*/permissions,/**/lineage/*"
```

**Path Pattern Syntax**:

- `/user` - Exact match for the user field
- `/user/*` - Direct children of user (e.g., `/user/name`, `/user/email`)
- `/user/**` - User field and all descendants at any depth
- `/*/comments/*` - Comments field under any parent

##### 3. **Combined Filtering**

When both operation and path filters are configured, only fields matching BOTH criteria are instrumented:

```yaml
# Only instrument search results within specific operations
fieldLevelOperations: "searchAcrossEntities"
fieldLevelPaths: "/searchResults/**"
```

#### Advanced Options

```yaml
# Include field paths as metric tags (WARNING: high cardinality risk)
fieldLevelPathEnabled: false

# Include metrics for trivial property access
trivialDataFetchersEnabled: false
```

### Filtering Modes Explained

The instrumentation automatically determines the most efficient filtering mode:

1. **DISABLED**: Field-level metrics completely disabled
2. **ALL_FIELDS**: No filtering, all fields instrumented (highest overhead)
3. **BY_OPERATION**: Only instrument fields within specified operations
4. **BY_PATH**: Only instrument fields matching path patterns
5. **BY_BOTH**: Most restrictive - both operation and path must match

### Performance Considerations

#### Impact Assessment

Field-level instrumentation overhead varies by:

- **Query complexity**: More fields = more overhead
- **Resolver performance**: Fast resolvers have higher relative overhead
- **Filtering effectiveness**: Better targeting = less overhead

#### Best Practices

1. **Start Conservative**: Begin with field-level metrics disabled

   ```yaml
   fieldLevelEnabled: false
   ```

2. **Target Known Issues**: Enable selectively for problematic operations

   ```yaml
   fieldLevelEnabled: true
   fieldLevelOperations: "slowSearchQuery,complexLineageQuery"
   ```

3. **Use Path Patterns Wisely**: Focus on expensive resolver paths

   ```yaml
   fieldLevelPaths: "/search/**,/**/lineage/**"
   ```

4. **Avoid Path Tags in Production**: High cardinality risk

   ```yaml
   fieldLevelPathEnabled: false # Keep this false
   ```

5. **Monitor Instrumentation Overhead**: Track the `graphql.fields.instrumented` metric

### Example Configurations

#### Development Environment (Full Visibility)

```yaml
graphQL:
  metrics:
    enabled: true
    fieldLevelEnabled: true
    fieldLevelOperations: "" # All operations
    fieldLevelPathEnabled: true # Include paths for debugging
    trivialDataFetchersEnabled: true
```

#### Production - Targeted Monitoring

```yaml
graphQL:
  metrics:
    enabled: true
    fieldLevelEnabled: true
    fieldLevelOperations: "getSearchResultsForMultiple,searchAcrossLineage"
    fieldLevelPaths: "/search/results/*,/lineage/upstream/**,/lineage/downstream/**"
    fieldLevelPathEnabled: false
    trivialDataFetchersEnabled: false
```

#### Production - Minimal Overhead

```yaml
graphQL:
  metrics:
    enabled: true
    fieldLevelEnabled: false # Only request-level metrics
```

### Debugging Slow Queries

When investigating GraphQL performance issues:

1. **Enable request-level metrics first** to identify slow operations
2. **Temporarily enable field-level metrics** for the slow operation:
   ```yaml
   fieldLevelOperations: "problematicQuery"
   ```
3. **Analyze field duration metrics** to find bottlenecks
4. **Optionally enable path tags** (briefly) for precise identification:
   ```yaml
   fieldLevelPathEnabled: true # Temporary only!
   ```
5. **Optimize identified resolvers** and disable detailed instrumentation

### Integration with Monitoring Stack

The GraphQL metrics integrate seamlessly with DataHub's monitoring infrastructure:

- **Prometheus**: Metrics exposed at `/actuator/prometheus`
- **Grafana**: Create dashboards showing:
  - Request rates and latencies by operation
  - Error rates and types
  - Field resolver performance heatmaps
  - Top slow operations and fields

Example Prometheus queries:

```promql
# Average request duration by operation
rate(graphql_request_duration_seconds_sum[5m])
/ rate(graphql_request_duration_seconds_count[5m])

# Field resolver p99 latency
histogram_quantile(0.99,
  rate(graphql_field_duration_seconds_bucket[5m])
)

# Error rate by operation
rate(graphql_request_errors_total[5m])
```

## Kafka Consumer Instrumentation (Micrometer)

### Overview

DataHub provides comprehensive instrumentation for Kafka message consumption through Micrometer metrics, enabling
real-time monitoring of message queue latency and consumer performance. This instrumentation is critical for
maintaining data freshness SLAs and identifying processing bottlenecks across DataHub's event-driven architecture.

### Why Kafka Queue Time Monitoring Matters

Traditional Kafka lag monitoring only tells you "we're behind by 10,000 messages"
Without queue time metrics, you can't answer critical questions like "are we meeting our 5-minute data freshness SLA?"
or "which consumer groups are experiencing delays?"

#### Real-World Impact

Consider these scenarios:

Variable Production Rate:

- Morning: 100 messages/second → 1000 message lag = 10 seconds old
- Evening: 10 messages/second → 1000 message lag = 100 seconds old
- Same lag count, vastly different business impact!

Burst Traffic Patterns:

- Bulk ingestion creates 1M message backlog
- Are these messages from the last hour (recoverable) or last 24 hours (SLA breach)?

Consumer Group Performance:

- Real-time processors need < 1 minute latency
- Analytics consumers can tolerate 1 hour latency
- Different groups require different monitoring thresholds

### Architecture

Kafka queue time instrumentation is implemented across all DataHub consumers:

- MetadataChangeProposals (MCP) Processor - SQL entity updates
  - BatchMetadataChangeProposals (MCP) Processor - Bulk SQL entity updates
- MetadataChangeLog (MCL) Processor & Hooks - Elasticsearch & downstream aspect operations
- DataHubUsageEventsProcessor - Usage analytics events
- PlatformEventProcessor - Platform operations & external consumers

Each consumer automatically records queue time metrics using the message's embedded timestamp.

### Metrics Collected

#### Core Metric

Metric: `messaging.queue.time`

- Type: Timer with percentile histogram and configurable SLO buckets (use `histogram_quantile()` or SLO bucket rates for alerting — client-side `quantile` gauges are not exported)
- Unit: Milliseconds
- Tags:
  - `messaging.system`: `kafka` or `pgqueue`
  - `topic`: Logical topic name (e.g., `MetadataChangeProposal_v1`)
  - `consumer.group`: Consumer group ID (e.g., `generic-mce-consumer`)
  - `messaging.priority`: pgQueue WFQ band index only (omitted for Kafka)
- Use Case: Monitor end-to-end latency from message production to consumer processing

#### Statistical Distribution

The timer automatically tracks:

- Count: Total messages processed
- Sum: Cumulative queue time
- Max: Highest queue time observed
- Histogram buckets: `_bucket` series for percentile estimates via `histogram_quantile()` and SLO compliance
- SLO Buckets: Percentage of messages meeting latency targets

#### Configuration Guide

Default Configuration:

```yaml
kafka:
  consumer:
    metrics:
      # Service Level Objective buckets (seconds)
      slo: "300,1800,3600,10800,21600,43200" # 5m,30m,1h,3h,6h,12h

      # Maximum expected queue time
      maxExpectedValue: 86400 # 24 hours (seconds)
```

#### Key Monitoring Patterns

SLA Compliance Monitoring:

```promql
# Percentage of Kafka messages processed within 5-minute SLA
sum(rate(messaging_queue_time_seconds_bucket{le="300", messaging_system="kafka"}[5m])) by (topic)
/ sum(rate(messaging_queue_time_seconds_count{messaging_system="kafka"}[5m])) by (topic) * 100
```

Consumer Group Comparison:

```promql
# P99 queue time by consumer group (Kafka)
histogram_quantile(0.99,
  sum by (consumer_group, le) (
    rate(messaging_queue_time_seconds_bucket{messaging_system="kafka"}[5m])
  )
)
```

pgQueue priority bands:

```promql
histogram_quantile(0.99,
  sum by (topic, messaging_priority, le) (
    rate(messaging_queue_time_seconds_bucket{messaging_system="pgqueue"}[5m])
  )
)
```

#### Performance Considerations

Metric Cardinality:

The instrumentation is designed for low cardinality:

- Kafka: `messaging.system`, `topic`, `consumer.group`
- pgQueue: adds `messaging.priority` (bounded WFQ band count)
- No partition-level tags (avoiding explosion with high partition counts)
- No message-specific tags

Overhead Assessment:

- CPU Impact: Minimal - single timestamp calculation per message
- Memory Impact: ~5KB per topic/consumer-group combination
- Network Impact: Negligible - metrics aggregated before export

#### Migration from Legacy Metrics

Micrometer queue time metrics coexist with the legacy DropWizard `kafkaLag` histogram (name unchanged for JMX/Grafana compatibility):

- Legacy (JMX): class-scoped `kafkaLag` histogram — still emitted for Kafka and pgQueue consumers
- Micrometer: `messaging.queue.time` timer with `messaging.system` and related tags
- The deprecated Micrometer name `kafka.message.queue.time` is no longer emitted

The new metrics provide:

- Histogram-based percentile estimates (`histogram_quantile()` over `_bucket` series)
- SLO bucket tracking
- Multi-backend support
- Dimensional tagging

## DataHub Request Hook Latency Instrumentation (Micrometer)

### Overview

DataHub provides comprehensive instrumentation for measuring the latency from initial request submission to post-MCL
(Metadata Change Log) hook execution. This metric is crucial for understanding the end-to-end processing time of metadata
changes, including both the time spent in Kafka queues and the time taken to process through the system to the final hooks.

### Why Hook Latency Monitoring Matters

Traditional metrics only show individual component performance. Request hook latency provides the complete picture of how long
it takes for a metadata change to be fully processed through DataHub's pipeline:

- Request Submission: When a metadata change request is initially submitted
- Queue Time: Time spent in Kafka topics waiting to be consumed
- Processing Time: Time for the change to be persisted and processed
- Hook Execution: Final execution of MCL hooks

This end-to-end view is essential for:

- Meeting data freshness SLAs
- Identifying bottlenecks in the metadata pipeline
- Understanding the impact of system load on processing times
- Ensuring timely updates to downstream systems

### Configuration

Hook latency metrics are configured separately from Kafka consumer metrics to allow fine-tuning based on your specific requirements:

```yaml
datahub:
  metrics:
    # Measures the time from request to post-MCL hook execution
    hookLatency:
      # Percentiles to calculate for latency distribution
      percentiles: "0.5,0.95,0.99,0.999"

      # Service Level Objective buckets (seconds)
      # These define the latency targets you want to track
      slo: "300,1800,3000,10800,21600,43200" # 5m, 30m, 1h, 3h, 6h, 12h

      # Maximum expected latency (seconds)
      # Values above this are considered outliers
      maxExpectedValue: 86000 # 24 hours
```

### Metrics Collected

#### Core Metric

Metric: `datahub.request.hook.queue.time`

- Type: Timer with configurable percentiles and SLO buckets
- Unit: Milliseconds
- Tags:
  - `hook`: Name of the MCL hook being executed (e.g., "IngestionSchedulerHook", "SiblingsHook")
- Use Case: Monitor the complete latency from request submission to hook exe

#### Key Monitoring Patterns

SLA Compliance by Hook:

Monitor which hooks are meeting their latency SLAs:

```promql
# Percentage of requests processed within 5-minute SLA per hook
sum(rate(datahub_request_hook_queue_time_seconds_bucket{le="300"}[5m])) by (hook)
/ sum(rate(datahub_request_hook_queue_time_seconds_count[5m])) by (hook) * 100
```

Hook Performance Comparison:

Identify which hooks have the highest latency:

```promql
# P99 latency by hook
histogram_quantile(0.99,
  sum by (hook, le) (
    rate(datahub_request_hook_queue_time_seconds_bucket[5m])
  )
)
```

Latency Trends:

Track how hook latency changes over time:

```promql
# Average hook latency trend
avg by (hook) (
  rate(datahub_request_hook_queue_time_seconds_sum[5m])
  / rate(datahub_request_hook_queue_time_seconds_count[5m])
)
```

#### Implementation Details

The hook latency metric leverages the trace ID embedded in the system metadata of each request:

1. Trace ID Generation: Each request generates a unique trace ID with an embedded timestamp. A trace ID without a DataHub timestamp, which only occurs with `TRACE_INGRESS_PARENT_MODE=honor` and a `traceparent` from outside DataHub, is skipped
1. Propagation: The trace ID flows through the entire processing pipeline via system metadata
1. Measurement: When an MCL hook executes, the metric calculates the time difference between the current time and the trace ID timestamp
1. Recording: The latency is recorded as a timer metric with the hook name as a tag

#### Performance Considerations

- Overhead: Minimal - only requires trace ID extraction and time calculation per hook execution
- Cardinality: Low - only one tag (hook name) with typically < 20 unique values
- Accuracy: High - measures actual wall-clock time from request to hook execution

#### Relationship to Kafka Queue Time Metrics

While messaging queue time metrics (`messaging.queue.time`) measure the time messages spend in the queue before consumption, request hook
latency metrics provide the complete picture:

- Kafka Queue Time: Time from message production to consumption
- Hook Latency: Time from initial request to final hook execution

Together, these metrics help identify where delays occur:

- High Kafka queue time but low hook latency: Bottleneck in Kafka consumption
- Low Kafka queue time but high hook latency: Bottleneck in processing or persistence
- Both high: System-wide performance issues

## Aspect Size Validation Metrics

Emitted on all aspect writes (REST, GraphQL, MCP) to track sizes and detect oversized aspects.

**Metrics:**

- `aspectSizeValidation.prePatch.sizeDistribution` - Size distribution of existing aspects (tags: aspectName, sizeBucket)
- `aspectSizeValidation.postPatch.sizeDistribution` - Size distribution of aspects being written (tags: aspectName, sizeBucket)
- `aspectSizeValidation.prePatch.oversized` - Oversized aspects found in database (tags: aspectName, remediation)
- `aspectSizeValidation.postPatch.oversized` - Oversized aspects rejected during writes (tags: aspectName, remediation)
- `aspectSizeValidation.prePatch.warning` - Aspects approaching limit in database (tags: aspectName)
- `aspectSizeValidation.postPatch.warning` - Aspects approaching limit during writes (tags: aspectName)

**Configuration:**

See [Aspect Size Validation](mcp-mcl.md#aspect-size-validation) for details.

```yaml
datahub:
  validation:
    aspectSize:
      metrics:
        sizeBuckets: [1048576, 5242880, 10485760, 15728640]
```

Default buckets (1MB, 5MB, 10MB, 15MB) create ranges: 0-1MB, 1MB-5MB, 5MB-10MB, 10MB-15MB, 15MB+

## Primary storage read pool metrics

When [primary storage read pools](../deploy/primary-storage-read-pool.md) are enabled on GMS,
Micrometer counters track which pool served each resolution:

| Metric                                     | Tags                                                                          | Meaning                                                              |
| ------------------------------------------ | ----------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| `primary_storage_target_used`              | `target` (`PRIMARY` \| `READ`), `store` (`ebean` \| `cassandra`), `forUpdate` | Pool chosen for a resolver call                                      |
| `primary_storage_read_fallback_to_primary` | `store`                                                                       | READ preference requested but no read pool registered — used PRIMARY |

Example PromQL:

```promql
# Share of aspect reads using the read pool (non-locking only)
sum(rate(primary_storage_target_used_total{target="READ",forUpdate="false"}[5m]))
  /
sum(rate(primary_storage_target_used_total{forUpdate="false"}[5m]))

# Fallbacks — should stay near zero when read pool is enabled
rate(primary_storage_read_fallback_to_primary_total[5m])
```

## Product telemetry (Mixpanel) delivery metrics

GMS forwards product analytics events to Mixpanel on dedicated background worker threads, one per
sender (UI event tracking and the daily report), so a slow or unreachable Mixpanel endpoint never
holds a request thread or delays startup. Events are queued and dropped when the queue is full. One
counter reports what happened to each message:

| Metric                                | Tags                                       | Meaning                                                                   |
| ------------------------------------- | ------------------------------------------ | ------------------------------------------------------------------------- |
| `datahub.telemetry.mixpanel.messages` | `result` (`sent` \| `failed` \| `dropped`) | Messages delivered, refused or timed out, or shed when the queue was full |

Example PromQL:

```promql
# Telemetry non-delivery rate. Split by the result tag to tell endpoint failures (failed)
# from queue overflow (dropped); a sustained failed rate means the endpoint is unreachable
sum(rate(datahub_telemetry_mixpanel_messages_total{result!="sent"}[5m]))
  /
sum(rate(datahub_telemetry_mixpanel_messages_total[5m]))
```

## Cache Monitoring (Micrometer)

### Overview

Micrometer provides automatic instrumentation for cache implementations, offering deep insights into cache performance
and efficiency. This instrumentation is crucial for DataHub, where caching significantly impacts query performance and system load.

### Automatic Cache Metrics

When caches are registered with Micrometer, comprehensive metrics are automatically collected without code changes:

#### Core Metrics

- **`cache.size`** (Gauge) - Current number of entries in the cache
- **`cache.gets`** (Counter) - Cache access attempts, tagged with:
  - `result=hit` - Successful cache hits
  - `result=miss` - Cache misses requiring backend fetch
- **`cache.puts`** (Counter) - Number of entries added to cache
- **`cache.evictions`** (Counter) - Number of entries evicted
- **`cache.eviction.weight`** (Counter) - Total weight of evicted entries (for size-based eviction)

#### Derived Metrics

Calculate key performance indicators using Prometheus queries:

```promql
# Cache hit rate (should be >80% for hot caches)
sum(rate(cache_gets_total{result="hit"}[5m])) by (cache) /
sum(rate(cache_gets_total[5m])) by (cache)

# Cache miss rate
1 - (cache_hit_rate)

# Eviction rate (indicates cache pressure)
rate(cache_evictions_total[5m])
```

### DataHub Cache Configuration

DataHub uses multiple cache layers, each automatically instrumented:

#### 1. Entity Client Cache

```yaml
cache.client.entityClient:
  enabled: true
  maxBytes: 104857600 # 100MB
  entityAspectTTLSeconds:
    corpuser:
      corpUserInfo: 20 # Short TTL for frequently changing data
      corpUserKey: 300 # Longer TTL for stable data
    structuredProperty:
      propertyDefinition: 300
      structuredPropertyKey: 86400 # 1 day for very stable data
```

#### 2. Usage Statistics Cache

```yaml
cache.client.usageClient:
  enabled: true
  maxBytes: 52428800 # 50MB
  defaultTTLSeconds: 86400 # 1 day
  # Caches expensive usage calculations
```

#### 3. Search & Lineage Cache

```yaml
cache.search.lineage:
  ttlSeconds: 86400 # 1 day
```

### Monitoring Best Practices

#### Key Indicators to Watch

1. **Hit Rate by Cache Type**

   ```promql
   # Alert if hit rate drops below 70%
   cache_hit_rate < 0.7
   ```

2. **Memory Pressure**
   ```promql
   # High eviction rate relative to puts
   rate(cache_evictions_total[5m]) / rate(cache_puts_total[5m]) > 0.1
   ```

## Thread Pool Executor Monitoring (Micrometer)

### Overview

Micrometer automatically instruments Java `ThreadPoolExecutor` instances, providing crucial visibility into concurrency
bottlenecks and resource utilization. For DataHub's concurrent operations, this monitoring is essential for maintaining
performance under load.

### Automatic Executor Metrics

#### Pool State Metrics

- **`executor.pool.size`** (Gauge) - Current number of threads in pool
- **`executor.pool.core`** (Gauge) - Core (minimum) pool size
- **`executor.pool.max`** (Gauge) - Maximum allowed pool size
- **`executor.active`** (Gauge) - Threads actively executing tasks

#### Queue Metrics

- **`executor.queued`** (Gauge) - Tasks waiting in queue
- **`executor.queue.remaining`** (Gauge) - Available queue capacity

#### Performance Metrics

- **`executor.completed`** (Counter) - Total completed tasks
- **`executor.seconds`** (Timer) - Task execution time distribution
- **`executor.rejected`** (Counter) - Tasks rejected due to saturation

### DataHub Executor Configurations

#### 1. GraphQL Query Executor

```yaml
graphQL.concurrency:
  separateThreadPool: true
  scaleWithProcessors: false # true restores availableProcessors()*5 / *100 and SynchronousQueue
  corePoolSize: 40 # 8-core default (5 * 8); < 0 uses 5 * cores
  maxPoolSize: 800 # 8-core cap (100 * 8); <= 0 uses 100 * cores
  queueSize: 0 # 0 = SynchronousQueue (blocking GraphQL fan-out); > 0 = bounded queue
  keepAlive: 60 # Seconds before idle thread removal
```

#### 2. Batch Processing Executors

```yaml
entityClient.restli:
  get:
    batchConcurrency: 2 # Parallel batch processors
    batchQueueSize: 500 # Task buffer
    batchThreadKeepAlive: 60
  ingest:
    batchConcurrency: 2
    batchQueueSize: 500
```

#### 3. Search & Analytics Executors

```yaml
timeseriesAspectService.query:
  concurrency: 10 # Parallel query threads
  queueSize: 500 # Buffered queries
```

### Critical Monitoring Patterns

#### Saturation Detection

```promql
# Thread pool utilization (>0.8 indicates pressure)
executor_active / executor_pool_size > 0.8

# Queue filling up (>0.7 indicates backpressure)
executor_queued / (executor_queued + executor_queue_remaining) > 0.7
```

#### Rejection & Starvation

```promql
# Task rejections (should be zero)
rate(executor_rejected_total[1m]) > 0

# Thread starvation (all threads busy for extended period)
avg_over_time(executor_active[5m]) >= executor_pool_core
```

#### Performance Analysis

```promql
# Average task execution time
rate(executor_seconds_sum[5m]) / rate(executor_seconds_count[5m])

# Task throughput by executor
rate(executor_completed_total[5m])
```

### Tuning Guidelines

#### Symptoms & Solutions

| Symptom         | Metric Pattern           | Solution                        |
| --------------- | ------------------------ | ------------------------------- |
| High latency    | `executor_queued` rising | Increase pool size              |
| Rejections      | `executor_rejected` > 0  | Increase queue size or pool max |
| Memory pressure | Many idle threads        | Reduce `keepAlive` time         |
| CPU waste       | Low `executor_active`    | Reduce core pool size           |

#### Capacity Planning

1. **Measure baseline**: Monitor under normal load
2. **Stress test**: Identify saturation points
3. **Set alerts**:
   - Warning at 70% utilization
   - Critical at 90% utilization
4. **Auto-scale**: Consider dynamic pool sizing based on queue depth

## Distributed Tracing

Traces let us track the life of a request across multiple components. Each trace is consisted of multiple spans, which
are units of work, containing various context about the work being done as well as time taken to finish the work. By
looking at the trace, we can more easily identify performance bottlenecks.

We enable tracing by using the [OpenTelemetry java instrumentation library](https://github.com/open-telemetry/opentelemetry-java-instrumentation).
This project provides a Java agent JAR that is attached to java applications. The agent injects bytecode to capture
telemetry from popular libraries.

Using the agent we are able to

1. Plug and play different tracing tools based on the user's setup: Jaeger, Zipkin, or other tools
2. Get traces for Kafka, JDBC, and Elasticsearch without any additional code
3. Track traces of any function with a simple `@WithSpan` annotation

You can enable the agent by setting env variable `ENABLE_OTEL` to `true` for GMS and MAE/MCE consumers. In our
example [docker-compose](https://github.com/datahub-project/datahub/blob/master/docker/monitoring/docker-compose.monitoring.yml), we export metrics to a local Jaeger
instance by setting env variable `OTEL_TRACES_EXPORTER` to `jaeger`
and `OTEL_EXPORTER_JAEGER_ENDPOINT` to `http://jaeger-all-in-one:14250`, but you can easily change this behavior by
setting the correct env variables. Refer to
this [doc](https://github.com/open-telemetry/opentelemetry-java/blob/main/sdk-extensions/autoconfigure/README.md) for
all configs.

Once the above is set up, you should be able to see a detailed trace as a request is sent to GMS. We added
the `@WithSpan` annotation in various places to make the trace more readable. You should start to see traces in the
tracing collector of choice. Our example [docker-compose](https://github.com/datahub-project/datahub/blob/master/docker/monitoring/docker-compose.monitoring.yml) deploys
an instance of Jaeger with port 16686. The traces should be available at http://localhost:16686.

### Configuration Note

We recommend using either `grpc` or `http/protobuf`, configured using `OTEL_EXPORTER_OTLP_PROTOCOL`. Avoid using `http` will not work as expected due to the size of
the generated spans.

## Micrometer

DataHub is transitioning to Micrometer as its primary metrics framework, representing a significant upgrade in observability
capabilities. Micrometer is a vendor-neutral application metrics facade that provides a simple, consistent API for the most
popular monitoring systems, allowing you to instrument your JVM-based application code without vendor lock-in.

### Why Micrometer?

1. Native Spring Integration

   As DataHub uses Spring Boot, Micrometer provides seamless integration with:

   - Auto-configuration of common metrics
   - Built-in metrics for HTTP requests, JVM, caches, and more
   - Spring Boot Actuator endpoints for metrics exposure
   - Automatic instrumentation of Spring components

2. Multi-Backend Support

   Unlike the legacy DropWizard approach that primarily targets JMX, Micrometer natively supports:

   - Prometheus (recommended for cloud-native deployments)
   - JMX (for backward compatibility)
   - StatsD
   - CloudWatch
   - Datadog
   - New Relic
   - And many more...

3. Dimensional Metrics

   Micrometer embraces modern dimensional metrics with **labels/tags**, enabling:

   - Rich querying and aggregation capabilities
   - Better cardinality control
   - More flexible dashboards and alerts
   - Natural integration with cloud-native monitoring systems

## Micrometer Transition Plan

DataHub is undertaking a strategic transition from DropWizard metrics (exposed via JMX) to Micrometer, a modern vendor-neutral metrics facade.
This transition aims to provide better cloud-native monitoring capabilities while maintaining backward compatibility for existing
monitoring infrastructure.

### Current State

What We Have Now:

- Primary System: DropWizard metrics exposed through JMX
- Collection Method: Prometheus-JMX exporter scrapes JMX metrics
- Dashboards: Grafana dashboards consuming JMX-sourced metrics
- Code Pattern: MetricUtils class for creating counters and timers
- Integration: Basic Spring integration with manual metric creation

<p align="center">
  <img width="80%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/0f6ae5ae889ee4e780504ca566670867acf975ff/imgs/advanced/monitoring/monitoring_current.svg"/>
</p>

Limitations:

- JMX-centric approach limits monitoring backend options
- No unified observability (separate instrumentation for metrics and traces)
- No support for dimensional metrics and tags
- Manual instrumentation required for most components
- Legacy naming conventions without proper tagging

### Transition State

What We're Building:

- Primary System: Micrometer with native Prometheus support
- Collection Method: Direct Prometheus scraping via /actuator/prometheus
- Unified Telemetry: Single instrumentation point for both metrics and traces
- Modern Patterns: Dimensional metrics with rich tagging
- Multi-Backend: Support for Prometheus, StatsD, CloudWatch, Datadog, etc.
- Auto-Instrumentation: Automatic metrics for Spring components

<p align="center">
  <img width="80%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/0f6ae5ae889ee4e780504ca566670867acf975ff/imgs/advanced/monitoring/monitoring_transition.svg"/>
</p>

Key Decisions and Rationale:

1. Dual Registry Approach

   **Decision:** Run both systems in parallel with tag-based routing

   **Rationale:**

   - Zero downtime or disruption
   - Gradual migration at component level
   - Easy rollback if issues arise

2. Prometheus as Primary Target

   **Decision:** Focus on Prometheus for new metrics

   **Rationale:**

   - Industry standard for cloud-native applications
   - Rich query language and ecosystem
   - Better suited for dimensional metrics

3. Observation API Adoption

   **Decision:** Promote Observation API for new instrumentation

   **Rationale:**

   - Single instrumentation for metrics + traces
   - Reduced code complexity
   - Consistent naming across telemetry types

### API usage aggregation metrics

GMS aggregates API usage in-memory (`datahub.usage.aggregation`), flushes on a schedule, and exports to Micrometer. This is **operational** API usage metrics for Prometheus/Grafana — distinct from [product telemetry](../deploy/telemetry.md) (anonymous usage stats) and from Kafka `DataHubUsageEvent` product analytics.

**Architecture:** Requests are tagged at call sites with a `UsageOperation` key governed by `usage_operations.yaml`. Only explicitly tagged requests are recorded — untagged traffic is not aggregated. The in-memory store (`InMemoryUsageAggregationStore` in `com.linkedin.metadata.usage.store`) rolls up additive counters (requests, bytes) and distinct identity sets (active users/readers/writers), then flushes on a schedule, max window, or cardinality threshold via `AdaptiveFlushCoordinator`.

**Instrumentation:**

- **Classification:** Set `withUsageOperation(...)` on OpenAPI/Rest.li controllers, or rely on GraphQL classification in `SpringQueryContext` via `GraphqlUsageClassificationRegistry`. Direct Kafka/pgQueue MCP consumption on the MCE consumer records `metadata_ingest` with `request_api=messaging` when `USAGE_AGGREGATION_ENABLED=true` on MCE. Untagged routes (health checks, GraphiQL, admin) are not recorded. For GraphQL, named operations use `graphql.operation_names` entries in `usage_operations.yaml`; anonymous requests use `graphql.root_fields` overrides then code heuristics (`search*`, `scroll*`, `browse*`, `*Lineage*`). Entity GraphQL queries (including `getDataset`) classify as `metadata_query` because nested selections vary in cost — `metadata_read` is emitted from OpenAPI/Rest.li call sites only.
- **Input bytes:** `Content-Length` from the request when available (`buildOpenapi`, `buildGraphql`, and `buildRestli` apply this automatically). Omitted when streaming/chunked or length is unknown.
- **Output bytes:** Best-effort via `RequestContext.resolveResponseOutputBytes`; omitted (`null`) for streaming or chunked responses.

**Exported metrics (on flush, default every 60s):**

| Metric                            | Type    | Description                                                  |
| --------------------------------- | ------- | ------------------------------------------------------------ |
| `datahub_request_count`           | Counter | API requests per flush window                                |
| `datahub.usage.input_bytes`       | Counter | Request body bytes per window (all instrumented requests)    |
| `datahub.usage.output_bytes`      | Counter | Response body bytes per window                               |
| `datahub.usage.active_identities` | Gauge   | Unique active users/readers/writers in the last flush window |

**Tags:** `usage_operation`, `actor_class` (`regular` / `system` / `support`), `agent_class`, `request_api`, `auth_channel` (`session`, `pat`, `oauth`, `system`, `anonymous`, `unknown`) on request and byte counters. On `datahub.usage.active_identities`, only `identity_metric` (`active_users`, `active_readers`, `active_writers`) and `actor_class` are exported. The gauge is the count of **unique catalog identities** in that actor class during the flush window (one in-memory bucket per pair; empty windows publish `0` rather than omitting the series).

**Actor classification:**

| Tag / metric              | Source                                   | Meaning                                                                          |
| ------------------------- | ---------------------------------------- | -------------------------------------------------------------------------------- |
| `agent_class`             | User-Agent parsing (`AgentClass`)        | Client type: browser, CLI, ingestion, SDK, MCP, etc.                             |
| `actor_class`             | `UsageActorClassResolver` at record time | Usage bucket: `regular`, `system`, or `support` (support users and admin actors) |
| Legacy JMX `userCategory` | `UsageActorClass.fromActorUrn()`         | URN-only classification; support users remain `regular` on this path             |

**Distinct activity metrics** (each exported on `datahub.usage.active_identities` with an `identity_metric` tag; distinct identity sets are tracked **per `actor_class`** so regular, support, and system buckets do not mix):

- `active_users` — any catalog read, write, or operational activity
- `active_readers` — catalog reads **and** operational/admin activity (`activity_class: operation` in `usage_operations.yaml`)
- `active_writers` — catalog metadata writes and deletes (`activity_class: write` with `default_cost_units > 0` in `usage_operations.yaml`; zero-cost writes such as `other_write` count toward `active_users` only)

**MCE consumer:** Can run the same aggregation stack for queue-path `metadata_ingest` (`request_api=messaging`); MAE and upgrade force `datahub.usage.aggregation.enabled=false`. Async REST ingest is counted on GMS only — GMS stamps `X-DataHub-Usage-PreRecorded` on the outbound MCP `headers` map so MCE does not double-count (transport-agnostic across Kafka and pgQueue).

**Flush retries:** The store retries the Micrometer flush sink on failure. `UsageFlushSinkComposer` tracks which delegates already succeeded for a given batch and skips them on retry so counters are not double-counted.

**Flush window alignment (optional):** Set `USAGE_AGGREGATION_ALIGNMENT_PERIOD_SECONDS` to an arbitrary positive period in seconds (`0` default = disabled). Alignment **only splits** closed windows at the next UTC calendar boundary via `alignDown` / `nextBoundary` — it does **not** rewrite window open times to the grid floor. Mid-period windows keep process-relative open/close (`[start, flushTime)`); the next window opens at that flush Instant (or at the boundary Instant when a drain crosses one). Multiple batches per period are normal — sum additive counters and union distinct identities by grouping on `alignDown(window_start)` for the configured `N` seconds (examples: `60`, `300`, `3600`, `86400`). The coordinator still ticks on `USAGE_AGGREGATION_FLUSH_INTERVAL_SECONDS` (default 60s) and flushes before the next boundary when within one interval of it. Keep the flush interval > 0 when alignment is enabled; with `scheduledIntervalSeconds=0`, flushes rely on `maxWindowSeconds` and cardinality triggers only, which can miss boundary timing unless `maxWindowSeconds` divides the alignment period cleanly.

Only instrumented requests are aggregated. Set `USAGE_AGGREGATION_ENABLED=true` to enable (default `false` in `application.yaml`; Docker quickstart and debug compose default to `true`, with flush interval `30` and alignment period `3600`).

**Legacy JMX metrics:** `requestContext_{userCategory}_{agentClass}_{requestAPI}` Dropwizard counters are unchanged. `userCategory` is derived from `UsageActorClass.fromActorUrn()`.

**Example PromQL:**

```promql
sum by (usage_operation) (rate(datahub_request_count[5m]))
sum(rate(datahub.usage.input_bytes[5m]))
# Total metadata_ingest across GMS (openapi/restli) and MCE (messaging):
sum by (request_api) (rate(datahub_request_count{usage_operation="metadata_ingest"}[5m]))
```

`usage_operation` is bounded by the yaml-governed taxonomy (≤12 keys) — do not expect per-GraphQL-operation-name series.

### Future State

<p align="center">
  <img width="80%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/0f6ae5ae889ee4e780504ca566670867acf975ff/imgs/advanced/monitoring/monitoring_future.svg"/>
</p>

Once fully adopted, Micrometer will transform DataHub's observability from a collection of separate tools into a unified platform.
This means developers can focus on building features while getting comprehensive telemetry "for free."

Intelligent and Adaptive Monitoring

- Dynamic Instrumentation: Enable detailed metrics for specific entities or operations on-demand without code changes
- Environment-Aware Metrics: Automatically route metrics to Prometheus in Kubernetes, CloudWatch in AWS, or Azure Monitor in Azure
- Built-in SLO Tracking: Define Service Level Objectives declaratively and automatically track error budgets

Developer and Operator Experience

- Adding @Observed to a method automatically generates latency percentiles, error rates, and distributed trace spans
- Every service exposes golden signals (latency, traffic, errors, saturation) out-of-the-box
- Business metrics (entity ingestion rates, search performance) seamlessly correlate with system metrics
- Self-documenting telemetry where metrics, traces, and logs tell a coherent operational story

## DropWizard & JMX

We originally decided to use [Dropwizard Metrics](https://metrics.dropwizard.io/4.2.0/) to export custom metrics to JMX,
and then use [Prometheus-JMX exporter](https://github.com/prometheus/jmx_exporter) to export all JMX metrics to
Prometheus. This allows our code base to be independent of the metrics collection tool, making it easy for people to use
their tool of choice. You can enable the agent by setting env variable `ENABLE_PROMETHEUS` to `true` for GMS and MAE/MCE
consumers. Refer to this example [docker-compose](https://github.com/datahub-project/datahub/blob/master/docker/monitoring/docker-compose.monitoring.yml) for setting the
variables.

In our example [docker-compose](https://github.com/datahub-project/datahub/blob/master/docker/monitoring/docker-compose.monitoring.yml), we have configured prometheus to
scrape from 4318 ports of each container used by the JMX exporter to export metrics. We also configured grafana to
listen to prometheus and create useful dashboards. By default, we provide two
dashboards: [JVM dashboard](https://grafana.com/grafana/dashboards/14845) and DataHub dashboard.

**Micrometer (Spring Actuator / Play):** Docker images for GMS, MAE consumer, MCE consumer, and the Play frontend set
`MANAGEMENT_SERVER_PORT` to **4319** by default (see container `start.sh`). Micrometer Prometheus text is served at
`http://<container>:4319/actuator/prometheus` on a separate HTTP listener. The quickstart compose profile runs only two of these containers — `datahub-gms` and `datahub-frontend-react`, since it sets `MAE_CONSUMER_ENABLED` and `MCE_CONSUMER_ENABLED` on GMS instead of starting standalone consumers — and it `expose`s 4319 on both while additionally **publishing** the `datahub-gms` one to the host, so `localhost:4319` must be free. JVM/JMX metrics remain on **4318** when
`ENABLE_PROMETHEUS=true`. The example [prometheus.yaml](https://github.com/datahub-project/datahub/blob/master/docker/monitoring/prometheus.yaml) includes a `micrometer`
scrape job for port **4319**. Outside Docker, leave `MANAGEMENT_SERVER_PORT` unset so Actuator stays on the main
application port; set it when you want a separate management listener (Spring maps the env var to
`management.server.port`).

The Play frontend exports HTTP server pool gauges on that scrape, comparable to GMS Jetty
`jetty_threads_*` / `jetty_connections_*`. Request handling runs on Pekko's default dispatcher (a fork-join
pool shared with other Pekko actors). Pekko HTTP does not expose a live connection count, so the connection
series are the configured limits.

| Series                                                          | Meaning                                                   |
| --------------------------------------------------------------- | --------------------------------------------------------- |
| `play_http_threads_busy`                                        | Threads actively executing on the dispatcher              |
| `play_http_threads_idle`                                        | Dispatcher threads not executing                          |
| `play_http_threads_current`                                     | Current dispatcher pool size                              |
| `play_http_threads_jobs`                                        | Tasks queued on the dispatcher                            |
| `play_http_threads_parallelism`                                 | Live pool cap (saturation denominator)                    |
| `play_http_threads_config_min` / `play_http_threads_config_max` | Configured fork-join parallelism bounds                   |
| `play_http_connections_max`                                     | Configured `pekko.http.server.max-connections`            |
| `play_http_connections_backlog`                                 | Configured accept backlog                                 |
| `play_http_requests_inflight`                                   | Requests inside the Play filter chain, including `/admin` |

```promql
play_http_threads_busy / play_http_threads_parallelism
```

In the JVM dashboard, you can find detailed charts based on JVM metrics like CPU/memory/disk usage. In the DataHub
dashboard, you can find charts to monitor each endpoint and the kafka topics. Using the example implementation, go
to http://localhost:3001 to find the grafana dashboards! (Username: admin, PW: admin)

To make it easy to track various metrics within the code base, we created MetricUtils class. This util class creates a
central metric registry, sets up the JMX reporter, and provides convenient functions for setting up counters and timers.
You can run the following to create a counter and increment.

```java
metricUtils.counter(this.getClass(),"metricName").increment();
```

You can run the following to time a block of code.

```java
try(Timer.Context ignored=metricUtils.timer(this.getClass(),"timerName").timer()){
    ...block of code
    }
```

#### Enable monitoring through docker-compose

We provide some example configuration for enabling monitoring in
this [directory](https://github.com/datahub-project/datahub/tree/master/docker/monitoring). Take a look at the docker-compose
files, which adds necessary env variables to existing containers, and spawns new containers (Jaeger, Prometheus,
Grafana).

You can add in the above docker-compose using the `-f <<path-to-compose-file>>` when running docker-compose commands.
For instance,

```shell
docker compose --project-directory docker/profiles --profile quickstart \
  -f docker/monitoring/docker-compose.monitoring.yml \
  pull && \
docker compose --project-directory docker/profiles --profile quickstart -p datahub \
  -f docker/monitoring/docker-compose.monitoring.yml \
  up
```

For local development with debug images, use the `debug` profile instead of `quickstart`:

```shell
docker compose --project-directory docker/profiles --profile debug \
  -f docker/monitoring/docker-compose.monitoring.yml up
```

Or start the base stack with `./gradlew quickstartDebug` and add monitoring compose files as needed.

## Health check endpoint

`GET /admin` and `GET /health` on the main HTTP port (9002) are **deprecated** for health checks. Both still return `200 GOOD`, or `503` while graceful shutdown is in progress, and they do not call GMS. They remain only so existing monitors keep working. New checks, including Kubernetes probes and the Docker `HEALTHCHECK`, should use the management listener below. `datahub-dev` still calls `/admin` and should move off it before that route is removed.

Those routes run on the Play server. A burst of slow upstream calls holds Play connections (GMS proxy waits up to 120s; the OTEL collector, login, and SSO hold a connection too), and once that table is full a probe to port 9002 can connect and then time out waiting for headers. Liveness and readiness must not share that failure mode.

The management listener (`MANAGEMENT_SERVER_PORT`, default **4319**) starts whenever that port is set, including when Prometheus export is disabled. `/actuator/prometheus` is registered on the same port only when a Prometheus registry exists. The listener has its own thread pool. `GET /health/live` and `GET /health/ready` are counted on `frontend_management_health_inflight`. That is the management-port counterpart of Play's `play_http_requests_inflight`, which counts `/admin` and `/health` on port 9002 because those routes still run in the Play filter chain. A stuck management probe shows up on `frontend_management_health_inflight`; a saturated Play pool does not, because these paths never enter it.

| Path                | Meaning                                                                                                                                                                                                                                  |
| ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /health/live`  | **200** if this listener can run. Process is up. This is the restart signal (Docker `HEALTHCHECK` uses it). It does not check GMS, saturation, or shutdown.                                                                              |
| `GET /health/ready` | **200** when the process has finished starting, is not shutting down, and in-flight upstream calls are at or below the low-water mark. **503** while starting (`Starting`), shutting down (`Shutting down`), or saturated (`Saturated`). |

Readiness fails when in-flight upstream calls reach **90%** of `DATAHUB_FRONTEND_PROXY_MAX_IN_FLIGHT` (default **1024**, Pekko HTTP's `max-connections`) and recovers when they fall to **70%**. The 20% band stops readiness from flapping on a few requests without holding a pod out of rotation while a large share of the budget drains. GMS (`/api`, `/openapi`), login and signup, SSO, and in-flight OTEL forwards share that one budget. Browser trace export (`/otel/v1/traces`) also has its own cap of **100**, so a collector storm returns **503** before it can use the rest of the shared budget. At **100%** of the shared cap, a new call on those paths returns **503** with `Retry-After: 1` and is not forwarded. That sheds load before Play stops writing response headers.

Point Kubernetes liveness at `GET /health/live` and readiness at `GET /health/ready` on port **4319**. Do not prefix those paths with `DATAHUB_BASE_PATH`. Current Helm charts still probe `/admin` on port 9002 until the chart is updated. That chart change is the deprecation of `/admin` as a probe: stop pointing liveness and readiness at it, then remove the route in a later release once monitors have moved.

`/health/ready` does not mean GMS is healthy. A down or slow GMS should produce a fast proxy error (or 503 once the cap is hit) and can take the pod out of rotation. It should not restart the pod.
