package com.linkedin.metadata.kafka.listener.mcl;

import static com.linkedin.metadata.Constants.MDC_ASPECT_NAME;
import static com.linkedin.metadata.Constants.MDC_CHANGE_TYPE;
import static com.linkedin.metadata.Constants.MDC_ENTITY_TYPE;
import static com.linkedin.metadata.Constants.MDC_ENTITY_URN;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EventUtils;
import com.linkedin.metadata.kafka.hook.MetadataChangeLogHook;
import com.linkedin.metadata.kafka.listener.AbstractKafkaListener;
import com.linkedin.metadata.trace.TraceServiceImpl;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;

@Slf4j
public class MCLKafkaListener
    extends AbstractKafkaListener<MetadataChangeLog, MetadataChangeLogHook, GenericRecord> {

  private static final String WILDCARD = "*";
  private static final UnknownDataGuard UNKNOWN_DATA =
      UnknownDataGuard.forSite(MCLKafkaListener.class, "MCL");

  @Override
  public void consumeBatch(@Nonnull List<ConsumerRecord<String, GenericRecord>> consumerRecords) {
    for (ConsumerRecord<String, GenericRecord> record : consumerRecords) {
      consume(record);
    }
  }

  @Override
  @Nonnull
  public MetadataChangeLog convertRecord(@Nonnull GenericRecord record) throws IOException {
    return EventUtils.avroToPegasusMCL(record);
  }

  @Override
  protected void setMDCContext(MetadataChangeLog event) {
    Urn entityUrn = event.getEntityUrn();
    String aspectName = event.hasAspectName() ? event.getAspectName() : null;
    String entityType = event.hasEntityType() ? event.getEntityType() : null;
    ChangeType changeType = event.hasChangeType() ? event.getChangeType() : null;

    MDC.put(MDC_ENTITY_URN, Optional.ofNullable(entityUrn).map(Urn::toString).orElse(""));
    MDC.put(MDC_ASPECT_NAME, aspectName);
    MDC.put(MDC_ENTITY_TYPE, entityType);
    MDC.put(MDC_CHANGE_TYPE, Optional.ofNullable(changeType).map(ChangeType::toString).orElse(""));
  }

  @Override
  protected boolean shouldSkipProcessing(MetadataChangeLog event) {
    return shouldSkipMcl(event, aspectsToDrop, systemOperationContext);
  }

  @Override
  protected boolean shouldSkipHook(MetadataChangeLogHook hook, MetadataChangeLog event) {
    return MetadataChangeLogHook.isVersionSnapshotEventSkippedBy(hook, event);
  }

  @Override
  protected void logSkipped(MetadataChangeLog event) {
    if (isDroppedByConfig(event, aspectsToDrop)) {
      super.logSkipped(event);
    } else {
      logSkippedAsUnknown(event);
    }
  }

  /**
   * An MCL skipped because the registry retired or doesn't know its entity type or aspect was
   * already counted and logged (at most once a minute) by the guard, with the reason, so only its
   * urn and aspect are logged here: a backlog of such events would otherwise log every payload.
   */
  static void logSkippedAsUnknown(MetadataChangeLog event) {
    log.debug(
        "Skipping MCL retired from or unknown to the registry: {} {}",
        // The raw string: reading the urn field parses it, which throws for a malformed one.
        event.data().get("entityUrn"),
        event.hasAspectName() ? event.getAspectName() : null);
  }

  static boolean isDroppedByConfig(
      MetadataChangeLog event, Map<String, Set<String>> aspectsToDrop) {
    String entityType = event.hasEntityType() ? event.getEntityType() : null;
    String aspectName = event.hasAspectName() ? event.getAspectName() : null;
    return aspectsToDrop.getOrDefault(entityType, Collections.emptySet()).contains(aspectName)
        || aspectsToDrop.getOrDefault(WILDCARD, Collections.emptySet()).contains(aspectName);
  }

  /**
   * Shared filter: returns {@code true} when this MCL's entity-type + aspect matches the
   * aspects-to-drop configuration, names an entity type or aspect the registry retired, or (while
   * unknown data is tolerated) one the registry doesn't know. Used by both the Kafka listeners and
   * the pgQueue batch handler.
   */
  public static boolean shouldSkipMcl(
      MetadataChangeLog event,
      Map<String, Set<String>> aspectsToDrop,
      @Nonnull OperationContext opContext) {
    String entityType = event.hasEntityType() ? event.getEntityType() : null;
    String aspectName = event.hasAspectName() ? event.getAspectName() : null;

    if (isDroppedByConfig(event, aspectsToDrop)) {
      return true;
    }

    // A retired name's data is deleted by the cleanup step, whatever the tolerance flags say, and a
    // hook processing one of its MCLs could bring that data back. After a rollback, MCLs written by
    // the newer build can name entity types or aspects this build does not know. No hook can
    // process them, and hooks that look up their specs would throw and skip the rest of their
    // batch.
    return !handling()
        .admitEvent(
            UNKNOWN_DATA,
            opContext.getEntityRegistry(),
            opContext.getMetricUtils(),
            // Reading a malformed urn throws; pass null so the MCL reaches the hooks, which handle
            // it as they did before tolerance.
            UnknownDataGuard.urnOrNull(event::getEntityUrn),
            entityType,
            aspectName);
  }

  @Override
  protected List<String> getFineGrainedLoggingAttributes(MetadataChangeLog event) {
    List<String> attributes = new ArrayList<>();

    if (!fineGrainedLoggingEnabled) {
      return attributes;
    }

    String aspectName = event.hasAspectName() ? event.getAspectName() : null;
    String entityType = event.hasEntityType() ? event.getEntityType() : null;
    ChangeType changeType = event.hasChangeType() ? event.getChangeType() : null;

    if (aspectName != null) {
      attributes.add(MetricUtils.ASPECT_NAME);
      attributes.add(aspectName);
    }

    if (entityType != null) {
      attributes.add(MetricUtils.ENTITY_TYPE);
      attributes.add(entityType);
    }

    if (changeType != null) {
      attributes.add(MetricUtils.CHANGE_TYPE);
      attributes.add(changeType.name());
    }

    return attributes;
  }

  @Override
  protected SystemMetadata getSystemMetadata(MetadataChangeLog event) {
    return event.getSystemMetadata();
  }

  @Override
  protected String getEventDisplayString(MetadataChangeLog event) {
    return String.format(
        "urn: %s, aspect name: %s, entity type: %s, change type: %s",
        event.getEntityUrn(),
        event.hasAspectName() ? event.getAspectName() : null,
        event.hasEntityType() ? event.getEntityType() : null,
        event.hasChangeType() ? event.getChangeType() : null);
  }

  @Override
  protected void updateMetrics(String hookName, MetadataChangeLog event) {
    systemOperationContext
        .getMetricUtils()
        .ifPresent(
            metricUtils -> {
              Long requestEpochMillis =
                  TraceServiceImpl.extractTraceIdEpochMillis(event.getSystemMetadata());
              if (requestEpochMillis != null) {
                long currentTimeMillis = System.currentTimeMillis();
                long queueTimeMs = currentTimeMillis - requestEpochMillis;

                // Validate timestamp is reasonable to avoid ArithmeticException from overflow
                // when converting to nanoseconds. External trace IDs (e.g., from observability
                // tools) may not follow DataHub's trace ID format and can parse as invalid
                // timestamps.
                if (requestEpochMillis > 0
                    && requestEpochMillis <= currentTimeMillis
                    && queueTimeMs >= 0
                    && queueTimeMs < Long.MAX_VALUE / 1_000_000) {
                  // request
                  metricUtils
                      .getRegistry()
                      .timer(MetricUtils.DATAHUB_REQUEST_HOOK_QUEUE_TIME, "hook", hookName)
                      .record(Duration.ofMillis(queueTimeMs));
                } else {
                  log.debug(
                      "Skipping queue time metric recording for hook {} due to invalid timestamp: requestEpochMillis={}, queueTimeMs={}",
                      hookName,
                      requestEpochMillis,
                      queueTimeMs);
                }
              }
            });
  }
}
