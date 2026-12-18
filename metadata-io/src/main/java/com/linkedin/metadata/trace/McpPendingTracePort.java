package com.linkedin.metadata.trace;

import com.linkedin.common.urn.Urn;
import io.datahubproject.openapi.v1.models.TraceStorageStatus;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** Transport-neutral MCP log scan for async trace (Kafka {@link MCPTraceReader} or pgQueue). */
public interface McpPendingTracePort {

  /**
   * Same as {@link #tracePendingStatuses(Map, String, Long, boolean)} without skipping the cache.
   *
   * @param traceTimestampMillis when the trace started, decoded from a DataHub-issued trace ID, or
   *     null for a trace ID without one (e.g. one propagated from outside DataHub). The Kafka
   *     implementation needs it: it seeks the topic by time ({@code offsetsForTimes}), so callers
   *     must not pass null to it. The pgQueue implementation scans from the oldest retained message
   *     when it is null. {@link TraceServiceImpl} skips this call when there is no timestamp.
   */
  @Nonnull
  Map<Urn, Map<String, TraceStorageStatus>> tracePendingStatuses(
      @Nonnull Map<Urn, List<String>> urnAspectPairs,
      @Nonnull String traceId,
      @Nullable Long traceTimestampMillis);

  /**
   * Looks up the pending write status of each aspect in the MCP log.
   *
   * @param traceTimestampMillis when the trace started, decoded from a DataHub-issued trace ID, or
   *     null for a trace ID without one (e.g. one propagated from outside DataHub). The Kafka
   *     implementation needs it: it seeks the topic by time ({@code offsetsForTimes}), so callers
   *     must not pass null to it. The pgQueue implementation scans from the oldest retained message
   *     when it is null. {@link TraceServiceImpl} skips this call when there is no timestamp.
   */
  @Nonnull
  Map<Urn, Map<String, TraceStorageStatus>> tracePendingStatuses(
      @Nonnull Map<Urn, List<String>> urnAspectPairs,
      @Nonnull String traceId,
      @Nullable Long traceTimestampMillis,
      boolean skipCache);
}
