package com.linkedin.metadata.kafka;

import com.datahub.util.ModelUtils;
import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Entity;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.gms.factory.entityclient.RestliEntityClientFactory;
import com.linkedin.metadata.EventUtils;
import com.linkedin.metadata.entity.NewModelUtils;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.event.PgQueueEventProducer;
import com.linkedin.metadata.kafka.config.MetadataChangeEventsProcessorCondition;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.FailedMetadataChangeEvent;
import com.linkedin.mxe.MetadataChangeEvent;
import com.linkedin.mxe.Topics;
import com.linkedin.r2.RemoteInvocationException;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Import;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@Conditional(MetadataChangeEventsProcessorCondition.class)
@Import({RestliEntityClientFactory.class})
public class MetadataChangeEventsProcessor {

  private static final UnknownDataGuard RETIRED =
      UnknownDataGuard.forSite(
          MetadataChangeEventsProcessor.class, "MCE of a retired name (dropped)");

  @NonNull private final OperationContext systemOperationContext;
  private final SystemEntityClient entityClient;
  @Nullable private final Producer<String, IndexedRecord> kafkaProducer;
  @Nullable private final EventProducer kafkaEventProducer;

  @Value(
      "${FAILED_METADATA_CHANGE_EVENT_NAME:${KAFKA_FMCE_TOPIC_NAME:"
          + Topics.FAILED_METADATA_CHANGE_EVENT
          + "}}")
  private String fmceTopicName;

  @Value("${METADATA_CHANGE_EVENT_KAFKA_CONSUMER_GROUP_ID:mce-consumer-job-client}")
  private String mceConsumerGroupId;

  @Autowired
  public MetadataChangeEventsProcessor(
      @NonNull OperationContext systemOperationContext,
      SystemEntityClient entityClient,
      @Autowired(required = false) @Qualifier("kafkaProducer")
          Producer<String, IndexedRecord> kafkaProducer,
      @Autowired(required = false) @Qualifier("kafkaEventProducer")
          EventProducer kafkaEventProducer) {
    this.systemOperationContext = systemOperationContext;
    this.entityClient = entityClient;
    this.kafkaProducer = kafkaProducer;
    this.kafkaEventProducer = kafkaEventProducer;
  }

  /**
   * Used by {@link MetadataChangeEventsKafkaListener} (Kafka only; pgQueue does not consume MCE).
   */
  public void consume(final ConsumerRecord<String, GenericRecord> consumerRecord) {
    InboundMetadataEnvelope<GenericRecord> envelope =
        InboundMetadataEnvelope.fromKafka(consumerRecord, mceConsumerGroupId);
    systemOperationContext.withSpan(
        "consume",
        () -> {
          systemOperationContext
              .getMetricUtils()
              .ifPresent(
                  metricUtils ->
                      MetricUtils.recordInboundMessageQueueLag(
                          metricUtils,
                          this.getClass(),
                          envelope.getLogicalTopic(),
                          envelope.getConsumerGroupId() != null
                              ? envelope.getConsumerGroupId()
                              : mceConsumerGroupId,
                          envelope.getEnqueuedAtMillis(),
                          envelope.getMessagingSystem(),
                          envelope.getPriority()));
          processGenericRecord(envelope.getPayload(), envelope.getEnqueuedAtMillis());
        },
        MetricUtils.DROPWIZARD_NAME,
        MetricUtils.name(this.getClass(), "consume"));
  }

  private void processGenericRecord(GenericRecord record, long timestampMillis) {
    log.info(
        "Got MCE event (timestamp: {}) value size implied by Avro processing", timestampMillis);

    log.debug("Record {}", record);

    MetadataChangeEvent event = new MetadataChangeEvent();

    try {
      event = EventUtils.avroToPegasusMCE(record);
      log.debug("MetadataChangeEvent {}", event);
      if (event.hasProposedSnapshot()) {
        // Checked before the write as well: through the Rest.li client, GMS's rejection of a
        // retired name arrives as an HTTP error, which findIn below doesn't recognize.
        final Optional<RetiredNameException> retired = findRetired(event.getProposedSnapshot());
        if (retired.isPresent()) {
          skipRetired(event, retired.get());
          return;
        }
        processProposedSnapshot(event);
      }
    } catch (Throwable throwable) {
      final Optional<RetiredNameException> retired = RetiredNameException.findIn(throwable);
      if (retired.isPresent()) {
        skipRetired(event, retired.get());
        return;
      }
      log.error("MCE Processor Error", throwable);
      log.error("Message: {}", record);
      sendFailedMCE(event, throwable);
    }
  }

  /**
   * The rejection GMS gives a write of the snapshot when it names a retired name: its entity type,
   * an aspect retired from that type, or a retired entity type its urn's key holds. A snapshot
   * whose urn can't be read is left to GMS.
   */
  @Nonnull
  private Optional<RetiredNameException> findRetired(@Nonnull final Snapshot snapshotUnion) {
    final EntityRegistry entityRegistry = systemOperationContext.getEntityRegistry();
    // Most registries retire nothing; don't read every snapshot's aspects for them.
    if (RetiredNames.ofRegistry(entityRegistry).isEmpty()) {
      return Optional.empty();
    }
    final RecordTemplate snapshot = RecordUtils.getSelectedRecordTemplateFromUnion(snapshotUnion);
    final Urn urn = UnknownDataGuard.urnOrNull(() -> ModelUtils.getUrnFromSnapshot(snapshot));
    if (urn == null) {
      return Optional.empty();
    }
    final String entityType = urn.getEntityType();
    return ValidationApiUtils.findRetired(entityRegistry, entityType, null)
        .or(
            () ->
                NewModelUtils.getAspectsFromSnapshot(snapshot).stream()
                    .map(
                        aspect ->
                            ValidationApiUtils.findRetired(
                                entityRegistry, entityType, aspect.getKey()))
                    .flatMap(Optional::stream)
                    .findFirst())
        .or(() -> ValidationApiUtils.findRetiredInKey(entityRegistry, urn));
  }

  /**
   * Drops an event that names a retired name, without sending it to the failure topic: the cleanup
   * step deletes that name's data, and writing it again, or replaying it from the failure topic,
   * could bring that data back.
   */
  private void skipRetired(
      @Nonnull final MetadataChangeEvent event, @Nonnull final RetiredNameException retired) {
    RETIRED.skippedRetired(
        systemOperationContext.getMetricUtils(),
        retired.getRetiredName(),
        retired.getMessage(),
        event.hasProposedSnapshot()
            ? UnknownDataGuard.urnOrNull(
                () -> ModelUtils.getUrnFromSnapshotUnion(event.getProposedSnapshot()))
            : null);
  }

  private void sendFailedMCE(@Nonnull MetadataChangeEvent event, @Nonnull Throwable throwable) {
    final FailedMetadataChangeEvent failedMetadataChangeEvent =
        createFailedMCEEvent(event, throwable);
    try {
      final GenericRecord genericFailedMCERecord =
          EventUtils.pegasusToAvroFailedMCE(failedMetadataChangeEvent);
      log.debug("Sending FailedMessages to topic - {}", fmceTopicName);
      log.info(
          "Error while processing MCE: FailedMetadataChangeEvent - {}", failedMetadataChangeEvent);
      if (kafkaProducer != null) {
        kafkaProducer.send(new ProducerRecord<>(fmceTopicName, genericFailedMCERecord));
      } else if (kafkaEventProducer instanceof PgQueueEventProducer pq) {
        pq.publishRawTopicConfluentAvro(fmceTopicName, "", genericFailedMCERecord, "FMCE");
      } else {
        log.error(
            "Cannot emit FailedMetadataChangeEvent: no kafkaProducer and kafkaEventProducer is not PgQueueEventProducer");
      }
    } catch (IOException e) {
      log.error(
          "Error while sending FailedMetadataChangeEvent: Exception  - {}, FailedMetadataChangeEvent - {}",
          e.getStackTrace(),
          failedMetadataChangeEvent);
    }
  }

  @Nonnull
  private FailedMetadataChangeEvent createFailedMCEEvent(
      @Nonnull MetadataChangeEvent event, @Nonnull Throwable throwable) {
    final FailedMetadataChangeEvent fmce = new FailedMetadataChangeEvent();
    fmce.setError(ExceptionUtils.getStackTrace(throwable));
    fmce.setMetadataChangeEvent(event);
    return fmce;
  }

  @Deprecated
  private void processProposedSnapshot(@Nonnull MetadataChangeEvent metadataChangeEvent)
      throws RemoteInvocationException {
    final Snapshot snapshotUnion = metadataChangeEvent.getProposedSnapshot();
    final Entity entity = new Entity().setValue(snapshotUnion);
    entityClient.updateWithSystemMetadata(
        systemOperationContext, entity, metadataChangeEvent.getSystemMetadata());
  }
}
