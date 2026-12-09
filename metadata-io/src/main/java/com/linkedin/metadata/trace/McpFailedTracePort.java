package com.linkedin.metadata.trace;

import com.linkedin.common.urn.Urn;
import com.linkedin.mxe.FailedMetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Transport-neutral failed MCP topic scan for async trace. */
public interface McpFailedTracePort {

  /**
   * Finds the failed MCP for each aspect written under the trace ID, if any.
   *
   * @param traceTimestampMillis when the trace started, decoded from a DataHub-issued trace ID, or
   *     null for a trace ID without one (e.g. one propagated from outside DataHub). The Kafka
   *     implementation needs it: it seeks the topic by time ({@code offsetsForTimes}), so callers
   *     must not pass null to it. The pgQueue implementation scans from the oldest retained message
   *     when it is null. {@link TraceServiceImpl} skips this call when there is no timestamp.
   */
  @Nonnull
  Map<Urn, Map<String, Pair<ConsumerRecord<String, GenericRecord>, SystemMetadata>>> findMessages(
      @Nonnull Map<Urn, List<String>> urnAspectPairs,
      @Nonnull String traceId,
      @Nullable Long traceTimestampMillis);

  @Nonnull
  Optional<FailedMetadataChangeProposal> read(@Nullable GenericRecord genericRecord);
}
