package com.linkedin.metadata.kafka.batch;

import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;
import static com.linkedin.metadata.utils.metrics.MetricUtils.BATCH_SIZE_ATTR;
import static com.linkedin.mxe.ConsumerGroups.MCP_CONSUMER_GROUP_ID_VALUE;

import com.google.common.collect.Lists;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.client.EntityClientConfig;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.entityclient.RestliEntityClientFactory;
import com.linkedin.metadata.EventUtils;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.dao.throttle.ThrottleSensor;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.kafka.InboundRecordProperties;
import com.linkedin.metadata.kafka.config.batch.BatchMetadataChangeProposalProcessorCondition;
import com.linkedin.metadata.kafka.pause.ConsumerPauseSupport;
import com.linkedin.metadata.kafka.util.KafkaListenerUtil;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.mxe.Topics;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Import;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@Import({RestliEntityClientFactory.class})
@Conditional(BatchMetadataChangeProposalProcessorCondition.class)
@RequiredArgsConstructor
public class BatchMetadataChangeProposalsProcessor {

  /**
   * MCPs whose urn can't be parsed, dropped one by one while entity and aspect tolerance is on
   * (with it off, such an MCP fails the poll as before). The failure topic is keyed by the parsed
   * urn, so they can't be sent there.
   */
  static final String MALFORMED_URN_METRIC = "mcp.batch.malformed_urn";

  /**
   * MCPs for an entity type or aspect this build doesn't know whose send to the failure topic
   * failed, so they were dropped. The rest of the poll is still processed.
   */
  static final String UNKNOWN_DROPPED_METRIC = "mcp.batch.unknown_dropped";

  private static final UnknownDataGuard UNKNOWN_DATA =
      UnknownDataGuard.forSite(
          BatchMetadataChangeProposalsProcessor.class, "MCP (sent to the failure topic)");

  private static final UnknownDataGuard MALFORMED =
      UnknownDataGuard.forSite(BatchMetadataChangeProposalsProcessor.class, "MCP (dropped)");

  private static final UnknownDataGuard RETIRED =
      UnknownDataGuard.forSite(
          BatchMetadataChangeProposalsProcessor.class, "MCP of a retired name (dropped)");

  private static final String AVRO_SYSTEM_METADATA_FIELD = "systemMetadata";
  private static final String AVRO_PROPERTIES_FIELD = "properties";

  private static final Set<String> TELEMETRY_PROPERTY_KEYS =
      Set.of(
          SystemTelemetryContext.TELEMETRY_TRACE_KEY,
          SystemTelemetryContext.TELEMETRY_QUEUE_SPAN_KEY,
          SystemTelemetryContext.TELEMETRY_LOG_KEY,
          SystemTelemetryContext.TELEMETRY_ENQUEUED_AT);

  private final OperationContext systemOperationContext;
  private final SystemEntityClient entityClient;
  private final EventProducer kafkaProducer;

  @Qualifier("kafkaThrottle")
  private final ThrottleSensor kafkaThrottle;

  private final ConfigurationProvider provider;
  private final ConsumerPauseSupport consumerPauseSupport;
  // The entity client writes proposals in groups of its batchIngestSize.
  private final EntityClientConfig entityClientConfig;

  @Value(
      "${FAILED_METADATA_CHANGE_PROPOSAL_TOPIC_NAME:"
          + Topics.FAILED_METADATA_CHANGE_PROPOSAL
          + "}")
  private String fmcpTopicName;

  @Value(MCP_CONSUMER_GROUP_ID_VALUE)
  private String mceConsumerGroupId;

  @PostConstruct
  public void registerConsumerThrottle() {
    KafkaListenerUtil.registerThrottle(
        kafkaThrottle, provider, consumerPauseSupport, mceConsumerGroupId);
  }

  /**
   * Default-context entry point — used by tests and pgQueue batch poller paths that haven't been
   * sliced upstream. Equivalent to {@link #consume(OperationContext, List)} with the system
   * context.
   *
   * <p>The Kafka listener entry ({@link MCPBatchKafkaListenerRegistrar}) splits the inbound batch
   * into affinity slices and calls {@link #consume(OperationContext, List)} once per slice with
   * that slice's representative context.
   */
  public void consume(final List<ConsumerRecord<String, GenericRecord>> consumerRecords) {
    consume(systemOperationContext, consumerRecords);
  }

  /**
   * Entry point used by the affinity-aware Kafka listener. {@code sliceContext} is the
   * representative {@link OperationContext} for this slice — it threads through the consume span,
   * {@link SystemEntityClient#batchIngestProposals(OperationContext, java.util.List, boolean)}, and
   * any failure handling.
   */
  public void consume(
      @Nonnull final OperationContext sliceContext,
      final List<ConsumerRecord<String, GenericRecord>> consumerRecords) {
    consume(
        sliceContext,
        consumerRecords,
        consumerRecords.stream().map(InboundRecordProperties::fromKafka).toList());
  }

  /**
   * pgQueue entry point — same shape as the legacy Kafka-only call. Per-record properties (queue
   * lag) are supplied externally; the slice context defaults to the system context (pgQueue batches
   * are sliced upstream in the poller if needed).
   */
  public void consume(
      final List<ConsumerRecord<String, GenericRecord>> consumerRecords,
      @Nullable final List<InboundRecordProperties> inboundProperties) {
    consume(systemOperationContext, consumerRecords, inboundProperties);
  }

  /**
   * @param sliceContext slice-level OperationContext used for downstream calls (spans,
   *     batchIngestProposals, FMCP emission)
   * @param inboundProperties when non-null, same length as {@code consumerRecords}; per-record
   *     queue lag metadata for Kafka and pgQueue transports
   */
  public void consume(
      @Nonnull final OperationContext sliceContext,
      final List<ConsumerRecord<String, GenericRecord>> consumerRecords,
      @Nullable final List<InboundRecordProperties> inboundProperties) {

    String topicName = null;
    List<SystemMetadata> tracingSystemMetadataList = new ArrayList<>();

    for (int i = 0; i < consumerRecords.size(); i++) {
      ConsumerRecord<String, GenericRecord> consumerRecord = consumerRecords.get(i);
      InboundRecordProperties props =
          inboundProperties != null
              ? inboundProperties.get(i)
              : InboundRecordProperties.fromKafka(consumerRecord);
      systemOperationContext
          .getMetricUtils()
          .ifPresent(
              metricUtils ->
                  MetricUtils.recordInboundMessageQueueLag(
                      metricUtils,
                      this.getClass(),
                      consumerRecord.topic(),
                      mceConsumerGroupId,
                      props.getEnqueuedAtMillis(),
                      props.getMessagingSystem(),
                      props.getPriority()));
      final GenericRecord record = consumerRecord.value();

      if (topicName == null) {
        topicName = consumerRecord.topic();
      }

      log.debug(
          "Got MCP event key: {}, topic: {}, partition: {}, offset: {}, value size: {}, timestamp: {}",
          consumerRecord.key(),
          consumerRecord.topic(),
          consumerRecord.partition(),
          consumerRecord.offset(),
          consumerRecord.serializedValueSize(),
          consumerRecord.timestamp());

      SystemMetadata traceMetadata = getTelemetryTraceMetadata(record);
      if (traceMetadata != null) {
        tracingSystemMetadataList.add(traceMetadata);
      }
    }

    final String spanTopicName = topicName;
    sliceContext.withQueueSpan(
        "consume",
        tracingSystemMetadataList,
        spanTopicName,
        () -> {
          if (consumerRecords.isEmpty()) {
            log.info("No MCPs to process after deserialization");
            return;
          }
          processInBatches(sliceContext, consumerRecords);
        },
        BATCH_SIZE_ATTR,
        String.valueOf(consumerRecords.size()),
        MetricUtils.DROPWIZARD_NAME,
        MetricUtils.name(this.getClass(), "consume"));
  }

  /**
   * Stream-convert and sub-batch the poll's MCPs within the established span.
   *
   * <p>Each avro record is converted to a Pegasus MCP lazily and accumulated into a byte-budgeted
   * sub-batch; when the budget is exceeded the sub-batch is ingested and released, so only one
   * sub-batch of Pegasus MCPs is resident at a time (rather than the full poll).
   *
   * @param sliceContext slice-level OperationContext used for downstream ingest + FMCP emission
   * @param consumerRecords the avro records for this consume call
   */
  private void processInBatches(
      @Nonnull OperationContext sliceContext,
      List<ConsumerRecord<String, GenericRecord>> consumerRecords) {
    List<MetadataChangeProposal> currentBatch = new ArrayList<>();
    long currentBatchSize = 0;
    int totalProcessed = 0;

    for (ConsumerRecord<String, GenericRecord> consumerRecord : consumerRecords) {
      final GenericRecord record = consumerRecord.value();
      final MetadataChangeProposal mcp;
      try {
        mcp = EventUtils.avroToPegasusMCP(record);
        // Only GMS may set snapshot markers, so drop any that arrive on the MCP topic.
        VersionSnapshotMarker.strip(mcp.getSystemMetadata());
      } catch (IOException e) {
        log.error(
            "Unrecoverable message deserialization error. Cannot forward to failure topic.", e);
        continue;
      }
      // Checked whatever the tolerance flags say, and before a write's item is built, so that a
      // DELETE, which the batch drops as a no-op without failing, is counted like a write.
      final Optional<RetiredNameException> retired =
          ValidationApiUtils.findRetired(sliceContext.getEntityRegistry(), mcp);
      if (retired.isPresent()) {
        skipRetired(sliceContext, mcp, retired.get());
        continue;
      }
      // Batch validation rejects the whole batch for one invalid MCP, which sends every valid MCP
      // in it to the failure topic too. When tolerant, fail these individually instead:
      // - after a rollback, MCPs a newer build wrote for entities or aspects this build does not
      //   know;
      // - an MCP whose urn can't be parsed. Reading it throws, and out of this loop that would
      //   discard the whole poll without sending anything to the failure topic.
      // Strict handling keeps the batch behavior from before tolerance.
      if (handling().toleratesUnknownEntityAspect()) {
        final Urn urn = UnknownDataGuard.urnOrNull(mcp::getEntityUrn);
        if (urn == null && mcp.data().get("entityUrn") != null) {
          // The failure topic is keyed by the parsed urn, so this MCP can't be sent there. A urn
          // that can't be parsed is invalid in every version, so there is nothing to replay.
          MALFORMED.skippedBecause(
              Optional.empty(),
              "malformed urn",
              "its entity urn can't be parsed",
              mcp.data().get("entityUrn"));
          sliceContext
              .getMetricUtils()
              .ifPresent(m -> m.incrementMicrometer(MALFORMED_URN_METRIC, 1));
          continue;
        }
        if (!handling()
            .admitEvent(
                UNKNOWN_DATA,
                sliceContext.getEntityRegistry(),
                sliceContext.getMetricUtils(),
                urn,
                mcp.hasEntityType() ? mcp.getEntityType() : null,
                mcp.hasAspectName() ? mcp.getAspectName() : null)) {
          if (!sendToFailureTopic(
              sliceContext,
              mcp,
              new IllegalArgumentException(
                  String.format(
                      "Unknown entity type or aspect '%s/%s' — not in current registry.",
                      mcp.getEntityType(), mcp.getAspectName())))) {
            sliceContext
                .getMetricUtils()
                .ifPresent(m -> m.incrementMicrometer(UNKNOWN_DROPPED_METRIC, 1));
          }
          continue;
        }
      }
      long mcpSize = calculateMCPSize(mcp);

      // If adding this MCP would exceed the batch size limit, process the current batch first.
      // The limit is read only once currentBatch is non-empty, so a poll whose records all fail
      // deserialization never touches the config provider (matching the pre-streaming behaviour).
      if (!currentBatch.isEmpty()
          && currentBatchSize + mcpSize
              > provider.getMetadataChangeProposal().getConsumer().getBatch().getSize()) {
        processBatch(sliceContext, currentBatch, currentBatchSize);
        totalProcessed += currentBatch.size();
        log.debug(
            "Processed batch of {} MCPs, total processed so far: {}/{}",
            currentBatch.size(),
            totalProcessed,
            consumerRecords.size());

        // Reset for the next batch
        currentBatch = new ArrayList<>();
        currentBatchSize = 0;
      }

      // Add to the current batch
      currentBatch.add(mcp);
      currentBatchSize += mcpSize;
    }

    // Process any remaining records in the final batch
    if (!currentBatch.isEmpty()) {
      processBatch(sliceContext, currentBatch, currentBatchSize);
      totalProcessed += currentBatch.size();
      log.debug(
          "Processed final batch of {} MCPs, total processed: {}/{}",
          currentBatch.size(),
          totalProcessed,
          consumerRecords.size());
    }
  }

  /**
   * Drops a proposal that names a retired name, without sending it to the failure topic: the
   * cleanup step deletes that name's data, and writing it again, or replaying it from the failure
   * topic, could bring that data back.
   */
  private static void skipRetired(
      @Nonnull final OperationContext sliceContext,
      @Nonnull final MetadataChangeProposal mcp,
      @Nonnull final RetiredNameException retired) {
    RETIRED.skippedRetired(
        sliceContext.getMetricUtils(),
        retired.getRetiredName(),
        retired.getMessage(),
        UnknownDataGuard.urnOrNull(mcp::getEntityUrn));
  }

  /**
   * Sends one MCP this build can't apply to the failure topic, without failing the rest of the
   * poll. Returns whether it was sent.
   */
  private boolean sendToFailureTopic(
      @Nonnull final OperationContext sliceContext,
      @Nonnull final MetadataChangeProposal mcp,
      @Nonnull final Exception reason) {
    try {
      kafkaProducer.produceFailedMetadataChangeProposal(sliceContext, List.of(mcp), reason);
      return true;
    } catch (RuntimeException e) {
      // The MCP can't be applied by this build either way; don't let the failure topic abandon
      // the valid MCPs already collected in this poll. Propagating would make the Kafka error
      // handler retry and then discard the whole poll.
      log.error("Failed to send MCP to the failure topic: {}", reason.getMessage(), e);
      return false;
    }
  }

  /**
   * Process a batch of MCPs under the supplied slice context.
   *
   * @param sliceContext slice-level OperationContext used for ingest + FMCP emission
   * @param batch The MCPs to process
   */
  private void processBatch(
      @Nonnull OperationContext sliceContext, List<MetadataChangeProposal> batch, long batchBytes) {
    if (batch.isEmpty()) {
      return;
    }

    log.debug(
        "Processing batch of {} records, total size approximately {} bytes",
        batch.size(),
        batchBytes);

    // A batch holds unrelated queued proposals, so an invalid proposal must not fail the rest:
    // the entity client returns the proposals it rejected, and those alone are dead-lettered.
    // Each call carries one entity-client group. The client writes its versioned aspects in one
    // transaction, after any timeseries aspects. If a proposal in it adds a reference to an unknown
    // entity type, the client rejects that proposal and writes the rest one at a time. Any other
    // failure of the group write dead-letters just that group.
    for (List<MetadataChangeProposal> group :
        Lists.partition(batch, Math.max(1, entityClientConfig.getBatchIngestSize()))) {
      try {
        for (Pair<MetadataChangeProposal, Exception> rejected :
            entityClient.ingestValidProposals(sliceContext, group)) {
          final Optional<RetiredNameException> retired =
              RetiredNameException.findIn(rejected.getSecond());
          if (retired.isPresent()) {
            skipRetired(sliceContext, rejected.getFirst(), retired.get());
            continue;
          }
          deadLetter(sliceContext, List.of(rejected.getFirst()), rejected.getSecond());
        }
      } catch (Throwable throwable) {
        // Only a failed group write errors the consume span; a single rejected proposal does not,
        // since the rest of its group was written.
        Span.current().setStatus(StatusCode.ERROR, throwable.getMessage());
        deadLetter(sliceContext, group, throwable);
      }
    }
  }

  private void deadLetter(
      @Nonnull OperationContext sliceContext,
      List<MetadataChangeProposal> mcps,
      Throwable throwable) {
    log.error("MCP Processor Error", throwable);
    Span currentSpan = Span.current();
    currentSpan.recordException(throwable);
    currentSpan.setAttribute(MetricUtils.ERROR_TYPE, throwable.getClass().getName());

    kafkaProducer.produceFailedMetadataChangeProposal(sliceContext, mcps, throwable);
  }

  /**
   * Read the telemetry trace properties off an avro MCP's {@code systemMetadata.properties} map
   * into a lightweight, properties-only {@link SystemMetadata} — without converting the
   * (potentially large) aspect via {@link EventUtils#avroToPegasusMCP}. Returns {@code null} unless
   * the record carries both {@link SystemTelemetryContext#TELEMETRY_TRACE_KEY} and {@link
   * SystemTelemetryContext#TELEMETRY_QUEUE_SPAN_KEY}, mirroring the filter {@link
   * SystemTelemetryContext#withQueueSpan} applies.
   *
   * <p>{@code withQueueSpan}/{@code closeQueueSpan} only read {@code properties} (the trace id,
   * queue span id, log-tracing flag, and enqueued-at timestamp) off each entry, so this trimmed
   * SystemMetadata is all they need to link the consume span to the upstream trace and record queue
   * latency on the receive span.
   */
  @Nullable
  private SystemMetadata getTelemetryTraceMetadata(@Nullable GenericRecord record) {
    if (record == null
        || !(record.get(AVRO_SYSTEM_METADATA_FIELD) instanceof GenericRecord systemMetadataRecord)
        || !(systemMetadataRecord.get(AVRO_PROPERTIES_FIELD) instanceof Map<?, ?> avroProperties)) {
      return null;
    }

    // Avro deserializes map keys as Utf8, which never equals a String, so we can't look them up by
    // key — iterate and stringify, copying only the telemetry entries into a Pegasus StringMap.
    StringMap telemetryProps = new StringMap();
    for (Map.Entry<?, ?> entry : avroProperties.entrySet()) {
      String key = entry.getKey().toString();
      if (entry.getValue() != null && TELEMETRY_PROPERTY_KEYS.contains(key)) {
        telemetryProps.put(key, entry.getValue().toString());
      }
    }

    // Both ids are required for withQueueSpan to link the consume span to the upstream trace.
    if (!telemetryProps.containsKey(SystemTelemetryContext.TELEMETRY_TRACE_KEY)
        || !telemetryProps.containsKey(SystemTelemetryContext.TELEMETRY_QUEUE_SPAN_KEY)) {
      return null;
    }

    SystemMetadata systemMetadata = new SystemMetadata();
    systemMetadata.setProperties(telemetryProps);
    return systemMetadata;
  }

  /**
   * Calculate the size of a MetadataChangeProposal based on its aspect value
   *
   * @param mcp The MetadataChangeProposal
   * @return The size in bytes
   */
  private long calculateMCPSize(@Nullable MetadataChangeProposal mcp) {
    if (mcp == null) {
      return 0;
    }

    long size = 0;

    // Add size of aspect value if present
    if (mcp.getAspect() != null && mcp.getAspect().getValue() != null) {
      size += mcp.getAspect().getValue().length();
    }

    // Add a base size for the MCP structure itself and other fields
    size += 1000;

    return size;
  }
}
