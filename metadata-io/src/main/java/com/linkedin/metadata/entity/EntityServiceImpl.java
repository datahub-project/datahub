package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.entity.TransactionContext.DEFAULT_MAX_TRANSACTION_RETRY;
import static com.linkedin.metadata.telemetry.OpenTelemetryKeyConstants.*;
import static com.linkedin.metadata.utils.PegasusUtils.constructMCL;
import static com.linkedin.metadata.utils.PegasusUtils.getDataTemplateClassFromSchema;
import static com.linkedin.metadata.utils.PegasusUtils.urnToEntityName;
import static com.linkedin.metadata.utils.SystemMetadataUtils.createDefaultSystemMetadata;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;
import static com.linkedin.metadata.utils.metrics.ExceptionUtils.collectMetrics;
import static com.linkedin.metadata.utils.metrics.MetricUtils.BATCH_SIZE_ATTR;
import static io.datahubproject.metadata.context.SystemTelemetryContext.EVENT_SOURCE_KEY;
import static io.datahubproject.metadata.context.SystemTelemetryContext.SOURCE_IP_KEY;
import static io.datahubproject.metadata.context.SystemTelemetryContext.TELEMETRY_TRACE_KEY;

import com.datahub.util.RecordUtils;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Lists;
import com.google.common.collect.Streams;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.VersionedUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.common.urn.VersionedUrnUtils;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.schema.validation.ValidationResult;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.GetMode;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.SetMode;
import com.linkedin.data.template.StringMap;
import com.linkedin.data.template.UnionTemplate;
import com.linkedin.entity.Entity;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.Aspect;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.ReadItem;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.VersionedAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.utils.DefaultAspectsUtil;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.dao.throttle.APIThrottle;
import com.linkedin.metadata.dao.throttle.ThrottleControl;
import com.linkedin.metadata.dao.throttle.ThrottleEvent;
import com.linkedin.metadata.dao.throttle.ThrottleType;
import com.linkedin.metadata.datahubusage.DataHubUsageEventType;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.EbeanSystemAspect;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.DeleteItemImpl;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.lock.EntityWriteLock;
import com.linkedin.metadata.entity.lock.NoOpEntityWriteLock;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesResult;
import com.linkedin.metadata.entity.retention.BulkApplyRetentionArgs;
import com.linkedin.metadata.entity.retention.BulkApplyRetentionResult;
import com.linkedin.metadata.entity.retention.buffer.RetentionBuffer;
import com.linkedin.metadata.entity.semantic.SemanticNoOpComparator;
import com.linkedin.metadata.entity.validation.AspectDeletionRequest;
import com.linkedin.metadata.entity.validation.UnknownReferenceAddedException;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.graph.cache.SyncGraphInvalidationBatch;
import com.linkedin.metadata.graph.cache.service.EntityGraphSyncInvalidationSupport;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.query.ListUrnsResult;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.structuredproperties.util.RetiredUrnValues;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.EntityApiUtils;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.PegasusUtils;
import com.linkedin.metadata.utils.RecordTemplateValidator;
import com.linkedin.metadata.utils.SyncSearchIndexUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.UnknownReferenceMerger;
import com.linkedin.metadata.utils.UnknownSchemaValues;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataAuditOperation;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.metadata.context.ValidationContext;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import io.opentelemetry.sdk.trace.SpanProcessor;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.PersistenceException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/**
 * A class specifying create, update, and read operations against metadata entities and aspects by
 * primary key (urn).
 *
 * <p>This interface is meant to abstract away the storage concerns of these pieces of metadata,
 * permitting any underlying storage system to be used in materializing GMS domain objects, which
 * are implemented using Pegasus {@link RecordTemplate}s.
 *
 * <p>Internal versioning semantics =============================
 *
 * <p>The latest version of any aspect is set to 0 for efficient retrieval; in most cases the latest
 * state of an aspect will be the only fetched.
 *
 * <p>As such, 0 is treated as a special number. Once an aspect is no longer the latest, versions
 * will increment monotonically, starting from 1. Thus, the second-to-last version of an aspect will
 * be equal to total # versions of the aspect - 1.
 *
 * <p>For example, if there are 5 instances of a single aspect, the latest will have version 0, and
 * the second-to-last will have version 4. The "true" latest version of an aspect is always equal to
 * the highest stored version of a given aspect + 1.
 *
 * <p>Note that currently, implementations of this interface are responsible for producing Metadata
 * Change Log on ingestion using {@link #produceMCLAsync(OperationContext, MetadataChangeLog mcl)}.
 *
 * <p>TODO: Consider whether we can abstract away virtual versioning semantics to subclasses of this
 * class.
 */
@Slf4j
public class EntityServiceImpl implements EntityService<ChangeItemImpl> {
  // Same name as the indexing path's count of previous values from a newer version left out.
  @VisibleForTesting
  static final String PREVIOUS_FROM_NEWER_VERSION_OMITTED_METRIC =
      "mcl_previous_from_newer_version_omitted";

  private static final UnknownDataGuard UNKNOWN_MCL =
      UnknownDataGuard.forSite(EntityServiceImpl.class, "MCL");
  private static final UnknownDataGuard UNKNOWN_READ =
      UnknownDataGuard.forSite(EntityServiceImpl.class, "read of");
  private static final UnknownDataGuard KEPT_REFERENCES =
      UnknownDataGuard.forSite(EntityServiceImpl.class, "stored references in aspect write");
  private static final UnknownDataGuard KEPT_FIELDS =
      UnknownDataGuard.forSite(EntityServiceImpl.class, "stored unknown fields in aspect write");
  private static final UnknownDataGuard UNKNOWN_ROLLBACK_ROW =
      UnknownDataGuard.forSite(EntityServiceImpl.class, "rollback row (left in place)");

  /**
   * As described above, the latest version of an aspect should <b>always</b> take the value 0, with
   * monotonically increasing version incrementing as usual once the latest version is replaced.
   */
  protected final AspectDao aspectDao;

  @VisibleForTesting @Getter private final EventProducer producer;
  private RetentionService<ChangeItemImpl> retentionService;
  // Post-commit retention path only; NO_OP keeps the existing sync-DELETE behavior unchanged.
  private RetentionBuffer retentionBuffer = RetentionBuffer.NO_OP;
  private final Boolean alwaysEmitChangeLog;
  private final Boolean cdcModeChangeLog;
  @Nullable @Getter private SearchIndicesService updateIndicesService;
  private final PreProcessHooks preProcessHooks;
  protected static final int MAX_KEYS_PER_QUERY = 500;

  /** Versions of one aspect's history read per round when a rollback checks who wrote it. */
  @VisibleForTesting static final int HISTORY_PAGE_SIZE = 100;

  protected static final int MCP_SIDE_EFFECT_KAFKA_BATCH_SIZE = 500;

  private final Integer ebeanMaxTransactionRetry;
  private final boolean enableBrowseV2;
  // When true, retention runs after upsert commit (best-effort). When false, legacy in-tx path.
  private final boolean postCommitRetentionEnabled;
  private final com.linkedin.metadata.utils.metrics.MetricUtils metricUtils;

  // Pre-transaction write gate for the OL + scoped-retry mode. Default no-op; the real backend
  // (e.g. Hazelcast) is injected by EntityWriteLockFactory via setEntityWriteLock. Serializes
  // concurrent writers on the base URNs OFF the DB connection before the transaction opens, so a
  // hot key queues in the lock backend instead of thrashing CAS and pinning a pooled connection.
  // volatile: assigned once post-construction by setEntityWriteLock (Spring startup) before any
  // request thread reads it; volatile publishes that write safely to serving threads.
  @Nonnull private volatile EntityWriteLock entityWriteLock = new NoOpEntityWriteLock();

  private final boolean syncIngestStampingEnabled;

  /** Version snapshots are on; once on, the flag is never turned off. */
  private final boolean entitySnapshotting;

  /**
   * Compiled at startup. Disabled until {@link #setSemanticNoOpComparator} installs rules, so
   * unconfigured writes stay on {@code DataTemplateUtil.areEqual}.
   */
  @Nonnull
  private SemanticNoOpComparator semanticNoOpComparator = SemanticNoOpComparator.disabled();

  @Getter
  private final Map<Set<ThrottleType>, ThrottleEvent> throttleEvents = new ConcurrentHashMap<>();

  public EntityServiceImpl(
      @Nonnull final AspectDao aspectDao,
      @Nonnull final EventProducer producer,
      @Nonnull final PreProcessHooks preProcessHooks,
      @Nonnull final EntityServiceConfiguration entityServiceConfiguration,
      @javax.annotation.Nullable
          final com.linkedin.metadata.utils.metrics.MetricUtils metricUtils) {

    this.aspectDao = aspectDao;
    this.producer = producer;
    this.alwaysEmitChangeLog = entityServiceConfiguration.isAlwaysEmitChangeLog();
    this.cdcModeChangeLog = entityServiceConfiguration.isCdcModeChangeLog();
    this.preProcessHooks = preProcessHooks;
    ebeanMaxTransactionRetry =
        entityServiceConfiguration.getRetry() != null
            ? entityServiceConfiguration.getRetry()
            : DEFAULT_MAX_TRANSACTION_RETRY;
    this.enableBrowseV2 = entityServiceConfiguration.isEnableBrowseV2();
    this.postCommitRetentionEnabled = entityServiceConfiguration.isPostCommitRetentionEnabled();
    this.syncIngestStampingEnabled = entityServiceConfiguration.isSyncIngestStamping();
    this.entitySnapshotting = entityServiceConfiguration.isEntitySnapshotting();
    this.metricUtils = metricUtils;
    log.info("EntityService cdcModeChangeLog is {}", this.cdcModeChangeLog);
  }

  /**
   * Injects the pre-transaction write gate (OL + scoped mode). Defaults to a no-op; wired by {@code
   * EntityWriteLockFactory} to the configured backend.
   */
  public void setEntityWriteLock(@Nonnull final EntityWriteLock entityWriteLock) {
    this.entityWriteLock = entityWriteLock;
  }

  /** Installed by {@code EntityServiceFactory} after startup validation. */
  public void setSemanticNoOpComparator(@Nonnull SemanticNoOpComparator semanticNoOpComparator) {
    this.semanticNoOpComparator = semanticNoOpComparator;
  }

  @VisibleForTesting
  SemanticNoOpComparator getSemanticNoOpComparator() {
    return semanticNoOpComparator;
  }

  /** Shared no-op handle for the non-scoped path — avoids null-guarding every gate call site. */
  private static final EntityWriteLock.LockHandle NOOP_WRITE_GATE = () -> {};

  /**
   * Acquires the pre-transaction write gate on {@code gateKeys} when the gate is engaged (see
   * {@link #writeGateEngaged()}), otherwise returns a no-op handle. Keys are per-{@code (urn,
   * aspect)} — the actual CAS conflict unit — so cross-aspect writers on the same URN do not
   * serialize; see {@link #writeGateKey}. Use with try-with-resources; {@link
   * EntityWriteLock.LockHandle#close()} never throws. Centralizes the engaged check so ingest and
   * delete share one gate seam.
   */
  @Nonnull
  private EntityWriteLock.LockHandle acquireWriteGate(
      @Nonnull final OperationContext opContext, @Nonnull final Collection<String> gateKeys) {
    if (writeGateEngaged()) {
      return entityWriteLock.acquire(opContext, gateKeys);
    }
    return NOOP_WRITE_GATE;
  }

  /**
   * Whether a real pre-transaction write gate will serialize these writes: optimistic-locking mode
   * (the gate targets CAS thrash, not the FOR UPDATE path) with a non-no-op backend. Independent of
   * scoped retry — serializing hot-key writers off-connection helps under full-batch retry too.
   * Single source of truth so taking the gate and skipping the now-redundant DAO advisory lock
   * never disagree.
   *
   * <p>This is a static (config-level) decision, evaluated before {@code acquire()} runs. The gate
   * is best-effort: on acquire timeout or a Hazelcast outage it degrades to lockless CAS (not to
   * the advisory lock). So when the gate is engaged the advisory lock is skipped unconditionally —
   * it is NOT a per-write fallback for a failed gate acquire. CAS remains the correctness guard in
   * all cases; a degraded gate simply means that write gets plain OL behavior (bounded thrash). The
   * factory warns at startup when both the gate and the advisory are enabled.
   */
  private boolean writeGateEngaged() {
    return aspectDao.isOptimisticLockingEnabled() && entityWriteLock.isActive();
  }

  // Write-gate key separator. URNs are "urn:..." and aspect names are alphanumeric PDL identifiers,
  // neither of which contains '|', so "<urn>|<aspect>" is an unambiguous composite key. Matches the
  // DAO advisory's ADVISORY_LOCK_KEY_SEP so both aspect-level lock systems share one convention.
  private static final char WRITE_GATE_KEY_SEP = '|';

  /**
   * The write-gate key for one {@code (urn, aspect)} — the CAS conflict unit. CAS and {@code FOR
   * UPDATE} contend on the {@code (urn, aspect, version)} row, so two writers on the same URN but
   * different aspects share no row and must not share a gate key (URN-level keys would
   * over-serialize the common cross-aspect case).
   */
  static String writeGateKey(@Nonnull String urn, @Nonnull String aspectName) {
    return urn + WRITE_GATE_KEY_SEP + aspectName;
  }

  /** The write-gate keys a batch touches: one per {@code (urn, aspect)} written. */
  static List<String> writeGateKeys(@Nonnull Map<String, Set<String>> urnAspects) {
    return urnAspects.entrySet().stream()
        .flatMap(e -> e.getValue().stream().map(a -> writeGateKey(e.getKey(), a)))
        .collect(Collectors.toList());
  }

  /**
   * Function to perform an upsert of the content of a ChangeMCP using selective updates on columns
   *
   * @param changeMCP incoming change request
   * @param latestAspect the latest version of the aspect in-memory, it may not bethe latest version
   *     in the datastore latestAspect.getDatabaseAspect() - this is the latest version in the
   *     datastore
   * @return the system aspect to be persisted to the datastore
   */
  static SystemAspect applyUpsert(
      ChangeMCP changeMCP,
      SystemAspect latestAspect,
      @Nonnull List<com.linkedin.metadata.aspect.SystemAspectValidator> systemAspectValidators,
      @Nullable com.linkedin.metadata.config.AspectSizeValidationConfiguration validationConfig,
      @Nullable io.datahubproject.metadata.context.OperationContext opContext) {
    return applyUpsert(
        changeMCP,
        latestAspect,
        systemAspectValidators,
        validationConfig,
        opContext,
        SemanticNoOpComparator.disabled());
  }

  static SystemAspect applyUpsert(
      ChangeMCP changeMCP,
      SystemAspect latestAspect,
      @Nonnull List<com.linkedin.metadata.aspect.SystemAspectValidator> systemAspectValidators,
      @Nullable com.linkedin.metadata.config.AspectSizeValidationConfiguration validationConfig,
      @Nullable io.datahubproject.metadata.context.OperationContext opContext,
      @Nonnull SemanticNoOpComparator semanticNoOpComparator) {

    try {
      // Before the no-op check, so writing back what was read changes nothing.
      if (opContext != null && changeMCP.getRecordTemplate() != null) {
        // getDatabaseAspect() parses the stored row: both merges share one parse.
        final Supplier<Optional<SystemAspect>> storedRow =
            latestAspect == null
                ? Optional::empty
                : Suppliers.memoize(latestAspect::getDatabaseAspect);
        mergeStoredReferences(opContext, changeMCP, storedRow);
        keepRetiredPropertyValues(opContext, changeMCP, storedRow);
        mergeStoredFields(opContext, changeMCP, storedRow);
      }

      // This is the proposed version for this MCP, it can never be 0 (even if stored with row
      // version 0)
      long rowNextVersion = Math.max(1, changeMCP.getNextAspectVersion());

      // Incoming change's system metadata & increment
      SystemMetadata changeSystemMetadata =
          new SystemMetadata(changeMCP.getSystemMetadata().copy().data());
      changeSystemMetadata.setVersion(String.valueOf(rowNextVersion));
      changeMCP.setSystemMetadata(changeSystemMetadata);

      // aspectCreated is server-owned: a writer's value is never stored. Semantic refresh markers
      // order a recreated aspect after the deleted one by this time.
      AuditStamp created =
          latestAspect != null && latestAspect.getSystemMetadata() != null
              ? latestAspect.getSystemMetadata().getAspectCreated(GetMode.NULL)
              : null;
      if (latestAspect != null && latestAspect.getDatabaseAspect().isPresent()) {
        changeSystemMetadata.setAspectCreated(created, SetMode.REMOVE_IF_NULL);
      } else {
        // No stored row yet. An earlier upsert in this batch may already have stamped
        // aspectCreated; that time stays. Otherwise use the audit stamp, not aspectModified.
        if (created == null) {
          created = changeMCP.getAuditStamp();
        }
        changeSystemMetadata.setAspectCreated(created, SetMode.IGNORE_NULL);
      }

      if (latestAspect != null && latestAspect.getDatabaseAspect().isPresent()) {
        // update existing model

        String previousRunId =
            latestAspect
                .getDatabaseAspect()
                .map(ReadItem::getSystemMetadata)
                .map(dbSysMeta -> dbSysMeta.getRunId(GetMode.NULL))
                .orElse(null);

        // From the latest in-memory state (which may be changed from datastore)
        SystemMetadata latestSystemMetadata = latestAspect.getSystemMetadata();

        // Set the "last run id" to be the run id provided with the new system metadata. This
        // will be
        // stored in index
        latestSystemMetadata.setLastRunId(previousRunId, SetMode.REMOVE_IF_NULL);
        latestSystemMetadata.setLastObserved(
            changeSystemMetadata.getLastObserved(), SetMode.IGNORE_NULL);
        latestSystemMetadata.setRunId(changeSystemMetadata.getRunId(), SetMode.REMOVE_IF_NULL);
        latestSystemMetadata.setSchemaVersion(
            changeSystemMetadata.getSchemaVersion(), SetMode.IGNORE_NULL);

        // A write hook can change the proposal after the pre-merge comparison. That decision is
        // marked stale, including the version it collapsed and the metrics it counted.
        int rememberedMask = changeMCP.getSemanticNoOpStrategyMask();
        if ((rememberedMask & ChangeMCP.SEMANTIC_NO_OP_REWIND) != 0) {
          semanticNoOpComparator.rewindSuppression(
              changeMCP.getAspectName(), rememberedMask & ~ChangeMCP.SEMANTIC_NO_OP_REWIND);
          changeMCP.setSemanticNoOpStrategyMask(0);
        }

        // The pre-merge comparison runs before write hooks. A hook can fill in server-managed
        // fields (ownership.ownerTypes, for example) so the final body equals the stored row after
        // this write already advanced the in-memory row to its own version. Restore the stored
        // state so the comparison below keeps the stored version and no history row is written.
        latestAspect
            .getDatabaseAspect()
            .filter(
                databaseAspect ->
                    advancedByThisWrite(
                        latestSystemMetadata, databaseAspect.getSystemMetadata(), rowNextVersion))
            .filter(
                databaseAspect ->
                    DataTemplateUtil.areEqual(
                        databaseAspect.getRecordTemplate(), changeMCP.getRecordTemplate()))
            .ifPresent(
                databaseAspect ->
                    restoreStoredState(latestAspect, latestSystemMetadata, databaseAspect));

        // Check strict equality first. Besides avoiding a needless walk, this distinguishes a
        // semantic suppression from the persist-time rematch after a real update has already
        // copied the incoming body onto latestAspect.
        boolean bodiesEqual =
            DataTemplateUtil.areEqual(
                latestAspect.getRecordTemplate(), changeMCP.getRecordTemplate());
        boolean keepStoredVersion = bodiesEqual || changeMCP.isSemanticNoOp();
        if (!keepStoredVersion && semanticNoOpComparator.hasRules(changeMCP.getAspectName())) {
          int decision =
              semanticNoOpComparator.decide(
                  changeMCP.getAspectName(),
                  latestAspect.getRecordTemplate().data(),
                  changeMCP.getRecordTemplate().data());
          keepStoredVersion = decision >= 0;
          changeMCP.setSemanticNoOp(keepStoredVersion);
          if (keepStoredVersion) {
            changeMCP.setSemanticNoOpStrategyMask(decision);
            if (changeMCP.getSemanticNoOpProposedVersion() == 0) {
              changeMCP.setSemanticNoOpProposedVersion(rowNextVersion);
            }
          } else {
            changeMCP.setSemanticNoOpStrategyMask(0);
            changeMCP.setSemanticNoOpProposedVersion(0);
          }
        }

        if (!keepStoredVersion) {

          // update aspect, version, and audit info
          latestAspect.setRecordTemplate(changeMCP.getRecordTemplate());
          latestSystemMetadata.setVersion(changeSystemMetadata.getVersion());
          latestAspect.setAuditStamp(changeMCP.getAuditStamp());
          latestSystemMetadata.setAspectModified(
              changeSystemMetadata.getAspectModified(), SetMode.IGNORE_NULL);
        } else {
          // Do not increment version with the incoming change (match existing version)
          long matchVersion =
              Optional.ofNullable(latestSystemMetadata.getVersion())
                  .map(Long::valueOf)
                  .orElse(rowNextVersion);
          changeMCP.setNextAspectVersion(matchVersion);
          changeSystemMetadata.setVersion(String.valueOf(matchVersion));
          latestSystemMetadata.setVersion(String.valueOf(matchVersion));
        }

        // update previous - based on database aspect, populates MCL
        latestAspect.getDatabaseAspect().ifPresent(changeMCP::setPreviousSystemAspect);

        return latestAspect;
      } else {
        // insert
        return EbeanSystemAspect.builder()
            .systemAspectValidators(systemAspectValidators)
            .validationConfig(validationConfig)
            .operationContext(opContext)
            .forInsert(
                changeMCP.getUrn(),
                changeMCP.getAspectName(),
                changeMCP.getEntitySpec(),
                changeMCP.getAspectSpec(),
                changeMCP.getRecordTemplate(),
                changeMCP.getSystemMetadata(),
                changeMCP.getAuditStamp());
      }
    } catch (CloneNotSupportedException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * True when the in-memory row carries this write's proposed version rather than the stored one,
   * meaning an earlier pass of this same write advanced it.
   */
  private static boolean advancedByThisWrite(
      @Nonnull SystemMetadata latestSystemMetadata,
      @Nullable SystemMetadata storedSystemMetadata,
      long rowNextVersion) {
    String storedVersion =
        storedSystemMetadata == null ? null : storedSystemMetadata.getVersion(GetMode.NULL);
    String latestVersion = latestSystemMetadata.getVersion(GetMode.NULL);
    return storedVersion != null
        && !storedVersion.equals(latestVersion)
        && String.valueOf(rowNextVersion).equals(latestVersion);
  }

  /**
   * True when a later write in this batch already advanced the in-memory row past this item's
   * version. A row rewound below this item's version (by {@link #restoreStoredState}) is not
   * obsolete: this item must still apply its run metadata.
   */
  static boolean isObsoleteWrite(
      @Nullable SystemAspect latestAspect, @Nonnull ChangeMCP writeItem) {
    if (latestAspect == null) {
      return false;
    }
    String latestVersion = latestAspect.getSystemMetadata().getVersion();
    String itemVersion = writeItem.getSystemMetadata().getVersion();
    if (Objects.equals(latestVersion, itemVersion)) {
      return false;
    }
    try {
      return Long.parseLong(latestVersion) > Long.parseLong(itemVersion);
    } catch (NumberFormatException e) {
      return true;
    }
  }

  /**
   * Puts the stored body, audit stamp and version back on the in-memory row. Run metadata from the
   * incoming write (lastObserved, runId, lastRunId) is kept.
   */
  private static void restoreStoredState(
      @Nonnull SystemAspect latestAspect,
      @Nonnull SystemMetadata latestSystemMetadata,
      @Nonnull SystemAspect databaseAspect) {
    SystemMetadata storedSystemMetadata = databaseAspect.getSystemMetadata();
    latestAspect.setRecordTemplate(databaseAspect.getRecordTemplate());
    latestAspect.setAuditStamp(databaseAspect.getAuditStamp());
    latestSystemMetadata.setVersion(storedSystemMetadata.getVersion());
    latestSystemMetadata.setAspectModified(
        storedSystemMetadata.getAspectModified(GetMode.NULL), SetMode.REMOVE_IF_NULL);
    latestSystemMetadata.setAspectCreated(
        storedSystemMetadata.getAspectCreated(GetMode.NULL), SetMode.REMOVE_IF_NULL);
  }

  /**
   * Puts back, in the version a rollback makes the latest, the references to entity types this
   * version doesn't know (written by a newer version before a rollback), which reads drop: the
   * older row is deleted after the copy, so they would be lost. The rest stays as read, so the
   * restored record matches the system metadata copied with it (e.g. after a schema migration on
   * read).
   */
  private static void restoreStoredReferences(
      @Nonnull OperationContext opContext, @Nonnull final SystemAspect surviving) {
    // Lazy: getDatabaseAspect() parses the stored row, which only tolerant handling needs.
    handling()
        .mergeStoredReferences(
            surviving.getRecordTemplate(),
            () -> surviving.getDatabaseAspect().map(SystemAspect::getRecordTemplate).orElse(null),
            opContext.getEntityRegistry(),
            false);
  }

  /**
   * Keeps the stored references to entity types this version doesn't know (written by a newer
   * version before a rollback), which reads drop, in the aspect being written, and rejects a write
   * that adds one; a typo stays a client error. Compared with the stored row as written, not the
   * in-memory latest aspect, so applying it again changes nothing.
   *
   * <p>A system context with {@link OperationContext#withRetiredReferenceRemoval()}, which the
   * cleanup of retired entity types writes with (see {@link RetiredReferenceRemover}), removes the
   * stored references to retired entity types its request left out; every other one is kept.
   */
  private static void mergeStoredReferences(
      @Nonnull final OperationContext opContext,
      @Nonnull final ChangeMCP changeMCP,
      @Nonnull final Supplier<Optional<SystemAspect>> storedRow) {
    // Lazy: parsing the stored row is only needed by tolerant handling.
    final UnknownReferenceMerger.MergeResult result =
        handling()
            .mergeStoredReferences(
                changeMCP.getRecordTemplate(),
                () -> storedRow.get().map(SystemAspect::getRecordTemplate).orElse(null),
                opContext.getEntityRegistry(),
                opContext.removesRetiredReferences());
    if (!result.added().isEmpty()) {
      throw new UnknownReferenceAddedException(
          addedReferencesMessage(opContext.getEntityRegistry(), changeMCP, result.added()),
          changeMCP.getUrn(),
          changeMCP.getAspectName(),
          changeMCP.getMetadataChangeProposal());
    }
    if (result.preserved() > 0) {
      KEPT_REFERENCES.kept(
          opContext.getMetricUtils(),
          changeMCP.getAspectName(),
          result.preserved(),
          result.preserved()
              + " stored references to entity types this version doesn't know in "
              + changeMCP.getAspectName(),
          changeMCP.getUrn());
    }
  }

  /**
   * Why a write that adds references is rejected. A retired type is named as retired, as {@code
   * RetiredEntityReferenceValidator} names it, rather than as a type this version doesn't know.
   */
  @Nonnull
  private static String addedReferencesMessage(
      @Nonnull final EntityRegistry registry,
      @Nonnull final ChangeMCP changeMCP,
      @Nonnull final Set<String> added) {
    final RetiredNames retiredNames = registry.getRetiredNames();
    final Map<Boolean, List<String>> byRetired =
        added.stream()
            .sorted()
            .collect(
                Collectors.partitioningBy(
                    urn -> referencesRetiredEntityType(registry, retiredNames, urn)));
    final List<String> reasons = new ArrayList<>();
    if (!byRetired.get(true).isEmpty()) {
      reasons.add(
          "adds references to retired entity types: "
              + byRetired.get(true)
              + ". A write can keep or remove a reference the stored aspect holds, not add one");
    }
    if (!byRetired.get(false).isEmpty()) {
      reasons.add("references entity types this version doesn't know: " + byRetired.get(false));
    }
    return String.format(
        "Aspect %s of %s %s",
        changeMCP.getAspectName(), changeMCP.getUrn(), String.join("; it ", reasons));
  }

  private static boolean referencesRetiredEntityType(
      @Nonnull final EntityRegistry registry,
      @Nonnull final RetiredNames retiredNames,
      @Nonnull final String urn) {
    if (retiredNames.getEntities().isEmpty()) {
      return false;
    }
    final Urn parsed = UrnUtils.getUrn(urn);
    return retiredNames.isRetired(parsed.getEntityType())
        || (registry.findEntitySpec(parsed.getEntityType()).isPresent()
            && RegistryKnowledge.referencesUnknownEntityType(
                registry, parsed, retiredNames::isRetired));
  }

  /**
   * Keeps the stored structured property values that reference a retired entity type, which reads
   * hide, in the aspect being written (see {@link RetiredUrnValues#keep}). They are plain strings,
   * so {@link #mergeStoredReferences} doesn't see them: only the property's definition makes one a
   * urn. The cleanup's writes ({@link OperationContext#withRetiredReferenceRemoval()}) keep none.
   */
  private static void keepRetiredPropertyValues(
      @Nonnull final OperationContext opContext,
      @Nonnull final ChangeMCP changeMCP,
      @Nonnull final Supplier<Optional<SystemAspect>> storedRow) {
    final EntityRegistry registry = opContext.getEntityRegistry();
    if (!STRUCTURED_PROPERTIES_ASPECT_NAME.equals(changeMCP.getAspectName())
        || registry.getRetiredNames().getEntities().isEmpty()
        || opContext.removesRetiredReferences()) {
      return;
    }
    final RecordTemplate storedAspect =
        storedRow.get().map(SystemAspect::getRecordTemplate).orElse(null);
    if (storedAspect == null) {
      return;
    }
    final StructuredProperties stored = new StructuredProperties(storedAspect.data());
    final Set<Urn> properties = RetiredUrnValues.candidateProperties(List.of(stored), registry);
    if (properties.isEmpty()) {
      return;
    }
    final Map<Urn, StructuredPropertyDefinition> definitions =
        RetiredUrnValues.definitions(
            opContext
                .getAspectRetriever()
                .getLatestAspectObjects(
                    opContext, properties, Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)));
    final int kept =
        RetiredUrnValues.keep(
            new StructuredProperties(changeMCP.getRecordTemplate().data()),
            stored,
            definitions,
            registry);
    if (kept > 0) {
      KEPT_REFERENCES.kept(
          opContext.getMetricUtils(),
          changeMCP.getAspectName(),
          kept,
          kept + " stored structured property values referencing retired entity types",
          changeMCP.getUrn());
    }
  }

  /**
   * Keeps the stored fields this version's schema doesn't define (written by a newer version before
   * a rollback), which validating the write drops, in the aspect being written. Compared with the
   * stored row as written, not the in-memory latest aspect, so applying it again changes nothing.
   * Only rows written at this version's schema version of the aspect are merged; see {@link
   * #writtenAtSchemaVersion}.
   */
  private static void mergeStoredFields(
      @Nonnull final OperationContext opContext,
      @Nonnull final ChangeMCP changeMCP,
      @Nonnull final Supplier<Optional<SystemAspect>> storedRow) {
    // Lazy: parsing the stored row is only needed by tolerant handling.
    final int kept =
        handling()
            .mergeStoredFields(
                changeMCP.getRecordTemplate(),
                () ->
                    storedRow
                        .get()
                        .filter(
                            stored ->
                                writtenAtSchemaVersion(
                                    stored, changeMCP.getAspectSpec().getSchemaVersion()))
                        .map(SystemAspect::getRecordTemplate)
                        .orElse(null));
    // A write is applied when its batch is built and again when it is persisted, and each pass
    // merges again. The first pass sets the previous aspect, so the fields are counted once.
    if (kept > 0 && changeMCP.getPreviousSystemAspect() == null) {
      KEPT_FIELDS.kept(
          opContext.getMetricUtils(),
          changeMCP.getAspectName(),
          kept,
          kept + " stored fields this version doesn't define in " + changeMCP.getAspectName(),
          changeMCP.getUrn());
    }
  }

  /**
   * Only a row written at this schema version is merged. Adding an optional field doesn't bump the
   * version, so a newer build that only added fields writes this version too. An incompatible
   * change bumps it, so an older row's removed fields stay removed. A field derived from, or kept
   * in sync with, other fields must bump the version by hand: the bump tool treats it as additive,
   * and without a bump this merge keeps the newer row's copy while this write changes its source.
   * The stored tag is trusted as written; a client that sends systemMetadata.schemaVersion sets it.
   */
  private static boolean writtenAtSchemaVersion(
      @Nonnull final SystemAspect stored, final long schemaVersion) {
    final SystemMetadata systemMetadata = stored.getSystemMetadata();
    return systemMetadata != null
        && systemMetadata.hasSchemaVersion()
        && systemMetadata.getSchemaVersion() == schemaVersion;
  }

  public void setUpdateIndicesService(@Nullable SearchIndicesService updateIndicesService) {
    this.updateIndicesService = updateIndicesService;
  }

  public ThrottleControl handleThrottleEvent(ThrottleEvent throttleEvent) {
    final Set<ThrottleType> activeEvents = throttleEvent.getActiveThrottles();
    // store throttle event
    throttleEvents.put(activeEvents, throttleEvent);

    return ThrottleControl.builder()
        // clear throttle event
        .callback(clearThrottle -> throttleEvents.remove(clearThrottle.getDisabledThrottles()))
        .build();
  }

  @Override
  public RecordTemplate getLatestAspect(
      @Nonnull OperationContext opContext, @Nonnull Urn urn, @Nonnull String aspectName) {
    log.debug("Invoked getLatestAspect with urn {}, aspect {}", urn, aspectName);
    return getAspect(opContext, urn, aspectName, ASPECT_LATEST_VERSION);
  }

  /**
   * Retrieves the latest aspects corresponding to a batch of {@link Urn}s based on a provided set
   * of aspect names.
   *
   * @param urns set of urns to fetch aspects for
   * @param aspectNames aspects to fetch for each urn in urns set
   * @return a map of provided {@link Urn} to a List containing the requested aspects.
   */
  @Override
  public Map<Urn, List<RecordTemplate>> getLatestAspects(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<Urn> urns,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect) {

    Map<EntityAspectIdentifier, EntityAspect> batchGetResults =
        getLatestAspect(opContext, urns, aspectNames, false);

    // Fetch from db and populate urn -> aspect map.
    final Map<Urn, List<RecordTemplate>> urnToAspects = new HashMap<>();

    // Each urn should have some result, regardless of whether aspects are found in the DB.
    for (Urn urn : urns) {
      urnToAspects.putIfAbsent(urn, new ArrayList<>());
    }

    if (alwaysIncludeKeyAspect) {
      // Add "key" aspects for each urn. TODO: Replace this with a materialized key aspect.
      // Urns of entity types unknown to this build (after a version rollback) have no key spec,
      // so they keep an empty result instead of failing the whole batch.
      urnToAspects.keySet().stream()
          .filter(key -> admitRead(opContext, key))
          .forEach(
              key -> {
                final RecordTemplate keyAspect =
                    EntityApiUtils.buildKeyAspect(opContext.getEntityRegistry(), key);
                urnToAspects.get(key).add(keyAspect);
              });
    }

    List<SystemAspect> systemAspects =
        EntityUtils.toSystemAspects(
            opContext, opContext.getRetrieverContext(), batchGetResults.values());

    systemAspects.stream()
        // for now, don't add the key aspect here we have already added it above
        .filter(
            systemAspect ->
                !opContext
                    .getKeyAspectName(systemAspect.getUrn())
                    .equals(systemAspect.getAspectName()))
        .forEach(
            systemAspect ->
                urnToAspects
                    .computeIfAbsent(systemAspect.getUrn(), u -> new ArrayList<>())
                    .add(systemAspect.getRecordTemplate()));

    return urnToAspects;
  }

  @Nonnull
  @Override
  public Optional<SystemAspect> getLatestSystemAspect(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName) {
    return EntityUtils.toSystemAspects(
            opContext,
            opContext.getRetrieverContext(),
            getLatestAspect(opContext, Set.of(urn), Set.of(aspectName), false).values())
        .stream()
        .findFirst();
  }

  @Nonnull
  @Override
  public Map<String, RecordTemplate> getLatestAspectsForUrn(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Set<String> aspectNames,
      boolean forUpdate) {
    Map<EntityAspectIdentifier, EntityAspect> batchGetResults =
        getLatestAspect(opContext, new HashSet<>(Arrays.asList(urn)), aspectNames, forUpdate);

    return EntityUtils.toSystemAspects(
            opContext, opContext.getRetrieverContext(), batchGetResults.values())
        .stream()
        .map(
            systemAspect -> Pair.of(systemAspect.getAspectName(), systemAspect.getRecordTemplate()))
        .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
  }

  /**
   * Retrieves an aspect having a specific {@link Urn}, name, & version.
   *
   * <p>Note that once we drop support for legacy aspect-specific resources, we should make this a
   * protected method. Only visible for backwards compatibility.
   *
   * @param urn an urn associated with the requested aspect
   * @param aspectName name of the aspect requested
   * @param version specific version of the aspect being requests
   * @return the {@link RecordTemplate} representation of the requested aspect object, or null if
   *     one cannot be found
   */
  @Nullable
  @Override
  public RecordTemplate getAspect(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName,
      long version) {
    return getAspectVersionPair(opContext, urn, aspectName, version).getFirst();
  }

  public Pair<RecordTemplate, Long> getAspectVersionPair(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName,
      long version) {

    log.debug(
        "Invoked getAspect with urn: {}, aspectName: {}, version: {}", urn, aspectName, version);

    version = calculateVersionNumber(opContext, urn, aspectName, version);
    final EntityAspectIdentifier primaryKey =
        new EntityAspectIdentifier(urn.toString(), aspectName, version);
    final Optional<EntityAspect> maybeAspect =
        Optional.ofNullable(aspectDao.getAspect(opContext, primaryKey));

    return Pair.of(
        EntityUtils.toSystemAspect(
                opContext, opContext.getRetrieverContext(), maybeAspect.orElse(null))
            .map(SystemAspect::getRecordTemplate)
            .orElse(null),
        version);
  }

  /**
   * Retrieves the latest aspects for the given urn as dynamic aspect objects (Without having to
   * define union objects)
   *
   * @param entityName name of the entity to fetch
   * @param urn urn of entity to fetch
   * @param aspectNames set of aspects to fetch
   * @return a map of {@link Urn} to {@link Entity} object
   */
  @Nullable
  @Override
  public EntityResponse getEntityV2(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      @Nonnull final Urn urn,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect)
      throws URISyntaxException {
    return getEntitiesV2(
            opContext, entityName, Collections.singleton(urn), aspectNames, alwaysIncludeKeyAspect)
        .get(urn);
  }

  /**
   * Retrieves the latest aspects for the given set of urns as dynamic aspect objects (Without
   * having to define union objects)
   *
   * @param entityName name of the entity to fetch
   * @param urns set of urns to fetch
   * @param aspectNames set of aspects to fetch
   * @return a map of {@link Urn} to {@link Entity} object
   */
  @WithSpan
  @Override
  public Map<Urn, EntityResponse> getEntitiesV2(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      @Nonnull final Set<Urn> urns,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect)
      throws URISyntaxException {
    return getLatestEnvelopedAspects(opContext, urns, aspectNames, alwaysIncludeKeyAspect)
        .entrySet()
        .stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry -> EntityUtils.toEntityResponse(entry.getKey(), entry.getValue())));
  }

  /**
   * Retrieves the aspects for the given set of urns and versions as dynamic aspect objects (Without
   * having to define union objects)
   *
   * @param versionedUrns set of urns to fetch with versions of aspects specified in a specialized
   *     string
   * @param aspectNames set of aspects to fetch
   * @return a map of {@link Urn} to {@link Entity} object
   */
  @Override
  public Map<Urn, EntityResponse> getEntitiesVersionedV2(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<VersionedUrn> versionedUrns,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect)
      throws URISyntaxException {
    return getVersionedEnvelopedAspects(
            opContext, versionedUrns, aspectNames, alwaysIncludeKeyAspect)
        .entrySet()
        .stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry -> EntityUtils.toEntityResponse(entry.getKey(), entry.getValue())));
  }

  /**
   * Retrieves the latest aspects for the given set of urns as a list of enveloped aspects
   *
   * @param urns set of urns to fetch
   * @param aspectNames set of aspects to fetch
   * @return a map of {@link Urn} to {@link EntityAspect.EntitySystemAspect} object
   */
  @Override
  public Map<Urn, List<EnvelopedAspect>> getLatestEnvelopedAspects(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nonnull Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect) {

    return getEnvelopedVersionedAspects(
        opContext,
        urns.stream()
            .map(
                urn ->
                    Map.entry(
                        urn,
                        aspectNames.stream()
                            .map(aspectName -> Map.entry(aspectName, 0L))
                            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)),
        alwaysIncludeKeyAspect);
  }

  @Override
  public Map<Urn, List<EnvelopedAspect>> getEnvelopedVersionedAspects(
      @Nonnull OperationContext opContext,
      @Nonnull Map<Urn, Map<String, Long>> urnAspectVersions,
      boolean alwaysIncludeKeyAspect) {

    // we will always need to fetch latest aspects in case the requested version is version 0 being
    // requested with version != 0
    Map<Urn, Map<String, Set<Long>>> withLatest =
        urnAspectVersions.entrySet().stream()
            .map(
                entry ->
                    Map.entry(
                        entry.getKey(),
                        entry.getValue().entrySet().stream()
                            .map(
                                aspectEntry ->
                                    Map.entry(
                                        aspectEntry.getKey(),
                                        Stream.of(0L, aspectEntry.getValue())
                                            .collect(Collectors.toSet())))
                            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    Map<Urn, List<EnvelopedAspect>> latestResult =
        getEnvelopedVersionedAspectsInternal(opContext, withLatest, alwaysIncludeKeyAspect);

    return latestResult.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                a ->
                    a.getValue().stream()
                        .filter(
                            v ->
                                matchVersion(v, urnAspectVersions.get(a.getKey()).get(v.getName())))
                        .collect(Collectors.toList())));
  }

  private static boolean matchVersion(
      @Nonnull EnvelopedAspect envelopedAspect, @Nullable Long expectedVersion) {
    if (expectedVersion == null) {
      return true;
    }
    if (Objects.equals(envelopedAspect.getVersion(GetMode.NULL), expectedVersion)) {
      return true;
    }
    if (envelopedAspect.hasSystemMetadata()
        && envelopedAspect.getSystemMetadata().hasVersion()
        && envelopedAspect.getSystemMetadata().getVersion() != null) {
      return Objects.equals(
          Long.parseLong(envelopedAspect.getSystemMetadata().getVersion()), expectedVersion);
    }

    return false;
  }

  private Map<Urn, List<EnvelopedAspect>> getEnvelopedVersionedAspectsInternal(
      @Nonnull OperationContext opContext,
      @Nonnull Map<Urn, Map<String, Set<Long>>> urnAspectVersions,
      boolean alwaysIncludeKeyAspect) {
    final Set<EntityAspectIdentifier> dbKeys =
        urnAspectVersions.entrySet().stream()
            .flatMap(
                entry -> {
                  Urn urn = entry.getKey();
                  return entry.getValue().entrySet().stream()
                      .flatMap(
                          aspectNameVersion ->
                              aspectNameVersion.getValue().stream()
                                  .map(
                                      version ->
                                          new EntityAspectIdentifier(
                                              urn.toString(),
                                              aspectNameVersion.getKey(),
                                              version)));
                })
            .collect(Collectors.toSet());

    return getCorrespondingAspects(opContext, dbKeys, alwaysIncludeKeyAspect);
  }

  /**
   * Retrieves the latest aspects for the given set of urns as a list of enveloped aspects
   *
   * @param versionedUrns set of urns to fetch with versions of aspects specified in a specialized
   *     string
   * @param aspectNames set of aspects to fetch
   * @return a map of {@link Urn} to {@link EnvelopedAspect} object
   */
  @Override
  public Map<Urn, List<EnvelopedAspect>> getVersionedEnvelopedAspects(
      @Nonnull OperationContext opContext,
      @Nonnull Set<VersionedUrn> versionedUrns,
      @Nonnull Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect)
      throws URISyntaxException {

    Map<String, Map<String, Long>> urnAspectVersionMap =
        versionedUrns.stream()
            .collect(
                Collectors.toMap(
                    versionedUrn -> versionedUrn.getUrn().toString(),
                    versionedUrn ->
                        VersionedUrnUtils.convertVersionStamp(versionedUrn.getVersionStamp())));

    // Cover full/partial versionStamp
    final Set<EntityAspectIdentifier> dbKeys =
        urnAspectVersionMap.entrySet().stream()
            .filter(entry -> !entry.getValue().isEmpty())
            .map(
                entry ->
                    aspectNames.stream()
                        .filter(aspectName -> entry.getValue().containsKey(aspectName))
                        .map(
                            aspectName ->
                                new EntityAspectIdentifier(
                                    entry.getKey(), aspectName, entry.getValue().get(aspectName)))
                        .collect(Collectors.toList()))
            .flatMap(List::stream)
            .collect(Collectors.toSet());

    // Cover empty versionStamp
    dbKeys.addAll(
        urnAspectVersionMap.entrySet().stream()
            .filter(entry -> entry.getValue().isEmpty())
            .map(
                entry ->
                    aspectNames.stream()
                        .map(
                            aspectName ->
                                new EntityAspectIdentifier(entry.getKey(), aspectName, 0L))
                        .collect(Collectors.toList()))
            .flatMap(List::stream)
            .collect(Collectors.toSet()));

    return getCorrespondingAspects(opContext, dbKeys, alwaysIncludeKeyAspect);
  }

  private Map<Urn, List<EnvelopedAspect>> getCorrespondingAspects(
      @Nonnull OperationContext opContext,
      Set<EntityAspectIdentifier> dbKeys,
      boolean alwaysIncludeKeyAspect) {

    // Urns of entity types unknown to this build (after a version rollback) are left out of the
    // result, as if not found, instead of failing the whole batch.
    final Set<EntityAspectIdentifier> knownDbKeys =
        dbKeys.stream()
            .filter(
                dbKey ->
                    handling()
                        .admitUrn(
                            UNKNOWN_READ,
                            opContext.getEntityRegistry(),
                            opContext.getMetricUtils(),
                            dbKey.getUrn(),
                            null))
            .collect(Collectors.toSet());

    Set<Urn> urns =
        knownDbKeys.stream()
            .map(dbKey -> UrnUtils.getUrn(dbKey.getUrn()))
            .collect(Collectors.toSet());

    final Map<EntityAspectIdentifier, EnvelopedAspect> envelopedAspectMap =
        getEnvelopedAspects(opContext, knownDbKeys);

    // Group result by Urn
    final Map<String, List<EnvelopedAspect>> urnToAspects =
        envelopedAspectMap.entrySet().stream()
            .collect(
                Collectors.groupingBy(
                    entry -> entry.getKey().getUrn(),
                    Collectors.mapping(Map.Entry::getValue, Collectors.toList())));

    final Map<Urn, List<EnvelopedAspect>> result = new HashMap<>();
    for (Urn urn : urns) {
      List<EnvelopedAspect> aspects =
          urnToAspects.getOrDefault(urn.toString(), Collections.emptyList());

      EnvelopedAspect keyAspect =
          EntityUtils.getKeyEnvelopedAspect(urn, opContext.getEntityRegistry());
      // Add key aspect if it does not exist in the returned aspects
      if (alwaysIncludeKeyAspect
          && (aspects.isEmpty()
              || aspects.stream()
                  .noneMatch(aspect -> keyAspect.getName().equals(aspect.getName())))) {
        result.put(
            urn, ImmutableList.<EnvelopedAspect>builder().addAll(aspects).add(keyAspect).build());
      } else {
        result.put(urn, aspects);
      }
    }
    return result;
  }

  /**
   * Retrieves the latest aspect for the given urn as a list of enveloped aspects
   *
   * @param entityName name of the entity to fetch
   * @param urn urn to fetch
   * @param aspectName name of the aspect to fetch
   * @return {@link EnvelopedAspect} object, or null if one cannot be found
   */
  @Override
  public EnvelopedAspect getLatestEnvelopedAspect(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName)
      throws Exception {
    return getLatestEnvelopedAspects(opContext, ImmutableSet.of(urn), ImmutableSet.of(aspectName))
        .getOrDefault(urn, Collections.emptyList())
        .stream()
        .filter(envelopedAspect -> envelopedAspect.getName().equals(aspectName))
        .findFirst()
        .orElse(null);
  }

  /** Retrieves an {@link VersionedAspect}, or null if one cannot be found. */
  @Nullable
  @Override
  public VersionedAspect getVersionedAspect(
      @Nonnull OperationContext opContext,
      @Nonnull Urn urn,
      @Nonnull String aspectName,
      long version) {

    log.debug(
        "Invoked getVersionedAspect with urn: {}, aspectName: {}, version: {}",
        urn,
        aspectName,
        version);

    VersionedAspect result = new VersionedAspect();

    Pair<RecordTemplate, Long> aspectRecord =
        getAspectVersionPair(opContext, urn, aspectName, version);
    if (aspectRecord.getFirst() == null) {
      return null;
    }

    Aspect resultAspect = new Aspect();

    RecordUtils.setSelectedRecordTemplateInUnion(resultAspect, aspectRecord.getFirst());
    result.setAspect(resultAspect);
    result.setVersion(aspectRecord.getSecond());

    return result;
  }

  /**
   * Retrieves a list of all aspects belonging to an entity of a particular type, sorted by urn.
   *
   * <p>Note that once we drop support for legacy 'getAllDataPlatforms' endpoint, we can drop
   * support for this unless otherwise required. Only visible for backwards compatibility.
   *
   * @param entityName name of the entity type the aspect belongs to, e.g. 'dataset'
   * @param aspectName name of the aspect requested, e.g. 'ownership'
   * @param start the starting index of the returned aspects, used in pagination
   * @param count the count of the aspects to be returned, used in pagination
   * @return a {@link ListResult} of {@link RecordTemplate}s representing the requested aspect.
   */
  @Nonnull
  @Override
  public ListResult<RecordTemplate> listLatestAspects(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      final int start,
      @Nullable Integer count) {

    log.debug(
        "Invoked listLatestAspects with entityName: {}, aspectName: {}, start: {}, count: {}",
        entityName,
        aspectName,
        start,
        count);

    final ListResult<String> aspectMetadataList =
        aspectDao.listLatestAspectMetadata(opContext, entityName, aspectName, start, count);

    List<EntityAspect> entityAspects = new ArrayList<>();
    for (int i = 0; i < aspectMetadataList.getValues().size(); i++) {
      EntityAspect entityAspect = new EntityAspect();
      entityAspect.setUrn(
          aspectMetadataList.getMetadata().getExtraInfos().get(i).getUrn().toString());
      entityAspect.setAspect(aspectName);
      entityAspect.setMetadata(aspectMetadataList.getValues().get(i));
      entityAspects.add(entityAspect);
    }

    return new ListResult<>(
        EntityUtils.toSystemAspects(opContext, opContext.getRetrieverContext(), entityAspects)
            .stream()
            .map(SystemAspect::getRecordTemplate)
            .collect(Collectors.toList()),
        aspectMetadataList.getMetadata(),
        aspectMetadataList.getNextStart(),
        aspectMetadataList.isHasNext(),
        aspectMetadataList.getTotalCount(),
        aspectMetadataList.getTotalPageCount(),
        aspectMetadataList.getPageSize());
  }

  /**
   * Common batch-like pattern used primarily in tests.
   *
   * @param entityUrn the entity urn
   * @param pairList list of aspects in pairs of aspect name and record template
   * @param auditStamp audit stamp
   * @param systemMetadata system metadata
   * @return update result
   */
  @Override
  public List<UpdateAspectResult> ingestAspects(
      @Nonnull OperationContext opContext,
      @Nonnull Urn entityUrn,
      List<Pair<String, RecordTemplate>> pairList,
      @Nonnull final AuditStamp auditStamp,
      SystemMetadata systemMetadata) {
    List<? extends MCPItem> items =
        pairList.stream()
            .map(
                pair ->
                    ChangeItemImpl.builder()
                        .urn(entityUrn)
                        .aspectName(pair.getKey())
                        .recordTemplate(pair.getValue())
                        .systemMetadata(systemMetadata)
                        .auditStamp(auditStamp)
                        .build(opContext.getAspectRetriever()))
            .collect(Collectors.toList());
    return ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        !cdcModeChangeLog,
        true);
  }

  /**
   * Ingests (inserts) a new version of an entity aspect & emits a {@link
   * com.linkedin.mxe.MetadataChangeLog}.
   *
   * @param aspectsBatch aspects to write
   * @param emitMCL whether a {@link com.linkedin.mxe.MetadataChangeLog} should be emitted in
   *     correspondence upon successful update
   * @return the {@link RecordTemplate} representation of the written aspect object
   */
  @Override
  public List<UpdateAspectResult> ingestAspects(
      @Nonnull OperationContext opContext,
      @Nonnull final AspectsBatch aspectsBatch,
      boolean emitMCL,
      boolean overwrite) {

    // Skip DB timer for empty batch
    if (aspectsBatch.getItems().size() == 0) {
      return Collections.emptyList();
    }

    // Handle throttling
    APIThrottle.evaluate(opContext, new HashSet<>(throttleEvents.values()), false);

    IngestAspectsResult ingestResults = ingestAspectsToLocalDB(opContext, aspectsBatch, overwrite);

    // Produce MCLs & run side effects
    List<MetadataChangeLog> mcls =
        ingestResults.getUpdateAspectResults().stream()
            .map(UpdateAspectResult::toMCL)
            .collect(Collectors.toList());

    List<UpdateAspectResult> updateAspectResults;

    List<MCLEmitResult> mclEmitResults;
    try {
      if (!cdcModeChangeLog && emitMCL) {
        mclEmitResults = produceMCLAsync(opContext, mcls);
      } else {
        // This results in pre-process being called here that may be potentially out-of-order.
        // when the CDC record is consumed, produceMCLAsync is called in the CDC order and
        // will result in pre-process being called again potentially overwriting this first
        // preprocess result.
        mclEmitResults =
            mcls.stream()
                .map(mcl -> Pair.of(preprocessEvent(opContext, mcl), mcl))
                .map(
                    preprocessResult ->
                        MCLEmitResult.builder()
                            .emitted(false)
                            .processedMCL(preprocessResult.getFirst())
                            .mclFuture(null)
                            .metadataChangeLog(preprocessResult.getSecond())
                            .build())
                .collect(Collectors.toList());
      }
      updateAspectResults =
          IntStream.range(0, ingestResults.getUpdateAspectResults().size())
              .mapToObj(
                  i -> {
                    UpdateAspectResult updateAspectResult =
                        ingestResults.getUpdateAspectResults().get(i);
                    MCLEmitResult mclEmitResult = mclEmitResults.get(i);
                    return updateAspectResult.toBuilder()
                        .mclFuture(mclEmitResult.getMclFuture())
                        .processedMCL(mclEmitResult.isProcessedMCL())
                        .build();
                  })
              .collect(Collectors.toList());

      // Produce FailedMCPs for tracing
      produceFailedMCPs(opContext, ingestResults);

      invalidateEntityGraphCacheOnSyncIngest(
          opContext, aspectsBatch, ingestResults.getUpdateAspectResults());
    } finally {
      // Retention is best-effort cleanup keyed only on the committed upsert results, not on MCL
      // output. Run it in a finally so a failure emitting MCLs / running side effects — all of
      // which happen after the upsert has already committed — cannot skip the prune (legacy in-tx
      // retention ran before MCL work; post-commit must not regress that). applyRetentionPostCommit
      // never throws (its own outer try/catch), so it cannot mask an in-flight exception here.
      applyRetentionPostCommit(opContext, ingestResults.getUpdateAspectResults());
    }

    return updateAspectResults;
  }

  private void invalidateEntityGraphCacheOnSyncIngest(
      @Nonnull OperationContext opContext,
      @Nonnull AspectsBatch aspectsBatch,
      @Nonnull List<UpdateAspectResult> updateResults) {
    SyncGraphInvalidationBatch batch =
        EntityGraphSyncInvalidationSupport.fromSyncIngestBatch(
            opContext, preProcessHooks, aspectsBatch, updateResults);
    if (!batch.isEmpty()) {
      opContext.getEntityGraphCache().invalidateOnSyncBatch(batch);
    }
  }

  /**
   * Builds retention contexts from upsert results. Previous version existence is implied by
   * oldValue != null. Results that wrote no history row (maxVersion == 0) and left the body
   * unchanged are skipped: there is nothing new to trim.
   *
   * @param updatedLatestAspects when non-null (legacy in-transaction path), restricts retention to
   *     urn/aspect pairs actually present in the post-upsert latest-aspect snapshot; when null
   *     (post-commit path), no such restriction is applied since that snapshot isn't available
   *     outside the transaction.
   */
  private List<RetentionService.RetentionContext> buildRetentionContexts(
      List<UpdateAspectResult> upsertResults,
      @Nullable Map<String, Map<String, SystemAspect>> updatedLatestAspects) {
    return upsertResults.stream()
        .filter(
            r ->
                updatedLatestAspects == null
                    || (updatedLatestAspects.containsKey(r.getUrn().toString())
                        && updatedLatestAspects
                            .get(r.getUrn().toString())
                            .containsKey(r.getRequest().getAspectName())))
        .filter(r -> !r.isSemanticNoOp())
        // Trim when this write added a history row, or changed the body. Body equality alone is not
        // enough: a write hook can make the final body equal after a history row was written. A
        // time-only policy writes no history row (maxVersion 0) but still ages out old rows.
        .filter(r -> r.getOldValue() != null && (r.getMaxVersion() > 0 || !r.isNoOp()))
        .map(
            r ->
                RetentionService.RetentionContext.builder()
                    .urn(r.getUrn())
                    .aspectName(r.getRequest().getAspectName())
                    .maxVersion(Optional.of(r.getMaxVersion()))
                    .build())
        .collect(Collectors.toList());
  }

  /**
   * Best-effort retention applied AFTER the upsert transaction commits. Failures are logged and
   * metric'd; they never throw, never retry, never poison the ingest batch. Only runs when
   * postCommitRetentionEnabled is true.
   *
   * <p>When a {@link RetentionBuffer} is wired and {@link RetentionBuffer#defersApply()} returns
   * true, retention keys are coalesced into the buffer for a background {@code RetentionDrainer} to
   * apply asynchronously. Otherwise (no buffer, i.e. {@link RetentionBuffer#NO_OP}), this falls
   * back to the original synchronous DELETE loop below.
   */
  @VisibleForTesting
  void applyRetentionPostCommit(
      @Nonnull OperationContext opContext, @Nonnull List<UpdateAspectResult> upsertResults) {
    if (!postCommitRetentionEnabled) {
      return;
    }
    if (retentionService == null) {
      log.warn("Retention service is missing!");
      return;
    }
    // Outer safety net: nothing in this method may propagate. The upsert has already committed,
    // so a retention bug must never fail the ingest call.
    try {
      List<RetentionService.RetentionContext> retentionBatch =
          // null updatedLatestAspects: post-commit has no in-tx snapshot; oldValue!=null filter
          // below is the sole eligibility gate (intentional — see buildRetentionContexts javadoc).
          buildRetentionContexts(upsertResults, null);
      if (retentionBatch.isEmpty()) {
        return;
      }

      if (retentionBuffer.defersApply()) {
        for (RetentionService.RetentionContext ctx : retentionBatch) {
          retentionBuffer.enqueue(
              opContext, ctx.getUrn(), ctx.getAspectName(), ctx.getMaxVersion().orElse(0L));
        }
        return;
      }

      opContext.withSpan(
          "retentionPostCommit",
          () -> {
            // Per-context try/catch: one bad DELETE must not abort the rest of the cleanup.
            for (RetentionService.RetentionContext ctx : retentionBatch) {
              try {
                retentionService.applyRetentionWithPolicyDefaults(opContext, List.of(ctx));
              } catch (Exception e) {
                // TODO: no retention_dlq table yet; do not claim DLQ. FMCP is for failed MCPs
                // only, not retention prune. For now: log + metric only.
                log.warn(
                    "Post-commit retention failed for urn={} aspect={}; recorded metric only (no"
                        + " DLQ yet). Upsert already committed; no data loss.",
                    ctx.getUrn(),
                    ctx.getAspectName(),
                    e);
                opContext
                    .getMetricUtils()
                    .ifPresent(
                        m ->
                            m.increment(
                                EntityServiceImpl.class, "post_commit_retention_failed", 1));
              }
            }
          },
          BATCH_SIZE_ATTR,
          String.valueOf(retentionBatch.size()));
    } catch (Exception e) {
      log.warn(
          "Post-commit retention batch failed unexpectedly; upsert already committed; no data"
              + " loss.",
          e);
      opContext
          .getMetricUtils()
          .ifPresent(m -> m.increment(EntityServiceImpl.class, "post_commit_retention_failed", 1));
    }
  }

  /**
   * Process post-commit MCPSideEffects
   *
   * @param mcls mcls generated
   */
  private void processPostCommitMCLSideEffects(
      @Nonnull OperationContext opContext, List<MetadataChangeLog> mcls) {
    processPostCommitMCLSideEffects(opContext, mcls, null);
  }

  /**
   * @param rollbackRunId the run being rolled back when the MCLs come from a run rollback deleting
   *     rows with no surviving version. Side effect writes to aspects that run still owns are
   *     dropped: the rollback removes those rows itself, and a cleanup write applied first would
   *     leave them with another run id, so the rollback would keep the entity as written by someone
   *     else.
   */
  private void processPostCommitMCLSideEffects(
      @Nonnull OperationContext opContext,
      List<MetadataChangeLog> mcls,
      @Nullable String rollbackRunId) {
    // A source write whose search update ran inline has its semanticContent side effects applied
    // inline too, so the embedding is in primary storage when the request returns.
    Map<Boolean, List<MetadataChangeLog>> byLane =
        mcls.stream()
            .collect(
                Collectors.partitioningBy(
                    mcl -> isSyncIndexUpdate(opContext, mcl), Collectors.toList()));
    if (!byLane.get(false).isEmpty()) {
      processPostCommitMCLSideEffects(opContext, byLane.get(false), false, rollbackRunId);
    }
    if (!byLane.get(true).isEmpty()) {
      processPostCommitMCLSideEffects(opContext, byLane.get(true), true, rollbackRunId);
    }
  }

  private void processPostCommitMCLSideEffects(
      @Nonnull OperationContext opContext,
      List<MetadataChangeLog> mcls,
      boolean synchronousSemanticApply,
      @Nullable String rollbackRunId) {
    log.debug("Considering {} MCLs post commit side effects.", mcls.size());
    List<MCLItem> batch =
        mcls.stream().map(mcl -> sideEffectItem(opContext, mcl)).collect(Collectors.toList());

    try (Stream<MCPItem> sideEffectStream =
        AspectsBatch.applyPostMCPSideEffects(opContext, batch, opContext.getRetrieverContext())) {
      List<MCPItem> sideEffects = sideEffectStream.collect(Collectors.toList());
      if (rollbackRunId != null) {
        sideEffects = withoutWritesToRunOwnedAspects(opContext, sideEffects, rollbackRunId);
      }
      applyPostCommitMcpSideEffects(opContext, sideEffects, synchronousSemanticApply);
    }
  }

  /**
   * The side effect writes of a run rollback, without those to an aspect the rollback will remove:
   * every stored version of it was written by the run. Applied first, such a write would make the
   * run no longer the aspect's only writer, and the rollback would keep the aspect and its entity.
   * The rollback removes that aspect itself, so the write is not needed. A write to an aspect with
   * an earlier version by someone else is kept: the rollback restores that version, which can still
   * reference what the rollback deleted.
   *
   * <p>Known limitation: the check runs when the side effect is produced, and the target row is
   * removed later in the same rollback. If another writer changes the target in between, the
   * rollback keeps that aspect and the dropped write is not retried, so its reference to the
   * deleted entity stays. This needs a concurrent write, during the rollback, to an aspect the run
   * wrote all of; the rollback keeps no record of dropped writes to replay afterwards.
   *
   * <p>Fails open: if the stored rows cannot be read, every write is kept, as without a run id.
   */
  @VisibleForTesting
  List<MCPItem> withoutWritesToRunOwnedAspects(
      @Nonnull OperationContext opContext,
      @Nonnull List<MCPItem> sideEffects,
      @Nonnull String runId) {
    final Map<String, Set<String>> targets = new HashMap<>();
    sideEffects.stream()
        .filter(item -> !ChangeType.DELETE.equals(item.getChangeType()))
        .forEach(
            item ->
                targets
                    .computeIfAbsent(item.getUrn().toString(), urn -> new HashSet<>())
                    .add(item.getAspectName()));
    if (targets.isEmpty()) {
      return sideEffects;
    }
    final Map<String, Set<String>> removedByRollback;
    try {
      // Primary: a lagging replica could still show a row the rollback has just restored.
      removedByRollback = aspectsOnlyWrittenByRun(primaryRead(opContext), targets, runId);
    } catch (RuntimeException e) {
      log.warn(
          "Rollback of run {} could not check which side effect writes target aspects the run wrote"
              + " all of; applying all of them. {} target entities, for example: {}",
          runId,
          targets.size(),
          targets.keySet().stream().limit(5).collect(Collectors.toList()),
          e);
      return sideEffects;
    }
    if (removedByRollback.isEmpty()) {
      return sideEffects;
    }
    return sideEffects.stream()
        .filter(
            item -> {
              if (ChangeType.DELETE.equals(item.getChangeType())) {
                return true;
              }
              final boolean removed =
                  removedByRollback
                      .getOrDefault(item.getUrn().toString(), Set.of())
                      .contains(item.getAspectName());
              if (removed) {
                log.debug(
                    "Rollback of run {} drops the {} side effect write to {}: the run wrote all of it",
                    runId,
                    item.getAspectName(),
                    item.getUrn());
              }
              return !removed;
            })
        .collect(Collectors.toList());
  }

  /**
   * The target aspects whose latest row and every history version were written by {@code runId}.
   * History is checked as the rollback walks it: down from the newest version to just above the
   * range's minimum, a missing version being a gap and skipped, and stopping at the first version
   * another writer wrote. One batched latest-row read covers all targets; only targets whose latest
   * row the run wrote get a version-range read. Their history is read in rounds of at most {@code
   * HISTORY_PAGE_SIZE} versions per target, each round in batched reads of at most {@code
   * MAX_KEYS_PER_QUERY} keys, and a target leaves the walk once another writer's version is found.
   * Runs only during a hard run rollback.
   */
  private Map<String, Set<String>> aspectsOnlyWrittenByRun(
      @Nonnull OperationContext primaryReadContext,
      @Nonnull Map<String, Set<String>> targets,
      @Nonnull String runId) {
    final Map<String, Map<String, SystemAspect>> latest =
        aspectDao.getLatestAspects(primaryReadContext, targets, false);
    // Per run-owned target: the next version to read (walking down) and the range's minimum.
    final Map<Pair<String, String>, long[]> walks = new HashMap<>();
    targets.forEach(
        (urn, aspectNames) ->
            aspectNames.forEach(
                aspectName -> {
                  final SystemAspect row = latest.getOrDefault(urn, Map.of()).get(aspectName);
                  if (row == null
                      || row.getSystemMetadata() == null
                      || !runId.equals(row.getSystemMetadata().getRunId(GetMode.NULL))) {
                    return;
                  }
                  final Pair<Long, Long> range =
                      aspectDao.getVersionRange(primaryReadContext, urn, aspectName);
                  // As the rollback's own guard: no range means the aspect is gone since the
                  // latest read, so nothing shows the run wrote it all and the write is kept.
                  if (range == null
                      || range.getFirst() == null
                      || range.getSecond() == null
                      || range.getFirst() < 0
                      || range.getSecond() < 0) {
                    return;
                  }
                  walks.put(
                      Pair.of(urn, aspectName), new long[] {range.getSecond(), range.getFirst()});
                }));
    final Map<String, Set<String>> removed = new HashMap<>();
    while (!walks.isEmpty()) {
      final Map<Pair<String, String>, List<EntityAspectIdentifier>> page = new HashMap<>();
      walks.forEach(
          (target, walk) -> {
            final List<EntityAspectIdentifier> keys = new ArrayList<>();
            for (long version = walk[0];
                version > walk[1] && keys.size() < HISTORY_PAGE_SIZE;
                version--) {
              keys.add(new EntityAspectIdentifier(target.getFirst(), target.getSecond(), version));
            }
            page.put(target, keys);
          });
      final Map<EntityAspectIdentifier, EntityAspect> history = new HashMap<>();
      Iterators.partition(
              page.values().stream().flatMap(List::stream).iterator(), MAX_KEYS_PER_QUERY)
          .forEachRemaining(
              chunk ->
                  history.putAll(
                      aspectDao.batchGet(primaryReadContext, ImmutableSet.copyOf(chunk), false)));
      page.forEach(
          (target, keys) -> {
            final boolean foreignFound =
                keys.stream()
                    .map(history::get)
                    .filter(Objects::nonNull)
                    .anyMatch(
                        version ->
                            !runId.equals(
                                SystemMetadataUtils.parseSystemMetadata(version.getSystemMetadata())
                                    .getRunId(GetMode.NULL)));
            final long[] walk = walks.get(target);
            walk[0] -= keys.size();
            if (foreignFound) {
              walks.remove(target);
            } else if (walk[0] <= walk[1]) {
              walks.remove(target);
              removed
                  .computeIfAbsent(target.getFirst(), u -> new HashSet<>())
                  .add(target.getSecond());
            }
          });
    }
    return removed;
  }

  /**
   * The item post-commit side effects run on. The write is already committed and its MCL produced,
   * so a previous value that fails validation here because a newer version wrote it (an enum symbol
   * only that version defines, for example) must not report an error for the save. As indexing
   * does, the side effects get that value unvalidated, so they still see what the save removed. As
   * for any other save, its fields this version doesn't define are trimmed, its references to
   * entity types this version doesn't know are removed unless the change is a DELETE, and the
   * previous system metadata is kept. A previous value invalid for another reason is left out and
   * counted in {@link #PREVIOUS_FROM_NEWER_VERSION_OMITTED_METRIC}, except on a DELETE, whose side
   * effects need it to know what to remove.
   */
  @VisibleForTesting
  static MCLItem sideEffectItem(
      @Nonnull OperationContext opContext, @Nonnull final MetadataChangeLog mcl) {
    try {
      return MCLItemImpl.builder().build(mcl, opContext.getAspectRetriever());
    } catch (ValidationException e) {
      final MCLItemImpl withoutPrevious =
          MCLItemImpl.withoutPreviousFromNewerVersion(mcl, opContext.getAspectRetriever());
      if (withoutPrevious == null) {
        throw e;
      }
      // The build above already read these bytes, so they deserialize here too.
      final RecordTemplate previous =
          GenericRecordUtils.deserializeAspect(
              mcl.getPreviousAspectValue().getValue(),
              mcl.getPreviousAspectValue().getContentType(),
              withoutPrevious.getAspectSpec());
      // As when the item is built: the references are removed only when there is a new value, the
      // way building the new value removed them. A DELETE has no new value, and its side effects
      // get the previous value in full.
      final boolean isDelete = withoutPrevious.getRecordTemplate() == null;
      if (!isDelete) {
        handling().stripUnknownReferences(previous, opContext.getEntityRegistry());
      }
      // As when the item is built, fields this version doesn't define are trimmed.
      final AtomicReference<ValidationResult> previousFailure = new AtomicReference<>();
      RecordTemplateValidator.validateTrim(previous, previousFailure::set);
      // The item holds a copy of the MCL without the previous value, which also dropped the
      // previous system metadata; side effects read it from there.
      withoutPrevious
          .getMetadataChangeLog()
          .setPreviousSystemMetadata(mcl.getPreviousSystemMetadata(), SetMode.IGNORE_NULL);
      // Side effects read the value through its typed getters, which only tolerate symbols and
      // members they don't know. A value invalid in another way (a required field a newer version
      // made optional, for example) would make them fail, so they run without it, as indexing
      // does, and the omission is counted so operators know to re-sync. A DELETE keeps it, as the
      // graph update does: its side effects remove what the previous value holds, and read only
      // what identifies it.
      if (!isDelete
          && previousFailure.get() != null
          && !UnknownSchemaValues.failsOnlyOnUnknownValues(previousFailure.get())) {
        opContext
            .getMetricUtils()
            .ifPresent(
                m ->
                    m.increment(
                        EntityServiceImpl.class, PREVIOUS_FROM_NEWER_VERSION_OMITTED_METRIC, 1));
        UNKNOWN_MCL.invalid(
            "previous:" + mcl.getEntityType() + "/" + mcl.getAspectName(),
            mcl.getAspectName()
                + "'s previous value, from a newer version (running post-commit side effects"
                + " without it): "
                + e.getMessage(),
            mcl.getEntityUrn());
        return withoutPrevious;
      }
      UNKNOWN_MCL.invalid(
          "previous:" + mcl.getEntityType() + "/" + mcl.getAspectName(),
          mcl.getAspectName()
              + "'s previous value, from a newer version (running post-commit side effects on it"
              + " unvalidated): "
              + e.getMessage(),
          mcl.getEntityUrn());
      return withoutPrevious.withPreviousRecordTemplate(previous);
    }
  }

  /**
   * Applies post-commit MCP side effects. Upserts go through async MCP produce (consumed later).
   * Deletes are applied synchronously via {@link #deleteAspect} — ChangeType.DELETE is not a valid
   * async MCP ingest change type end-to-end ({@link MCPItem#CHANGE_TYPES} / consumer sync ingest).
   */
  @VisibleForTesting
  void applyPostCommitMcpSideEffects(
      @Nonnull OperationContext opContext,
      @Nonnull List<MCPItem> sideEffects,
      boolean synchronousSemanticApply) {
    if (sideEffects.isEmpty()) {
      return;
    }

    List<MCPItem> deletes = new ArrayList<>();
    List<MCPItem> nonDeletes = new ArrayList<>();
    for (MCPItem item : sideEffects) {
      if (ChangeType.DELETE.equals(item.getChangeType())) {
        deletes.add(item);
      } else {
        nonDeletes.add(item);
      }
    }

    for (MCPItem delete : deletes) {
      try {
        boolean hardDelete =
            EntityUtils.shouldHardDeleteAspect(opContext, delete.getUrn(), delete.getAspectName());
        deleteAspect(
            opContext, delete.getUrn().toString(), delete.getAspectName(), Map.of(), hardDelete);
      } catch (Exception e) {
        log.error(
            "Failed post-commit side-effect delete for urn={} aspect={}: {}",
            delete.getUrn(),
            delete.getAspectName(),
            e.getMessage(),
            e);
        opContext
            .getMetricUtils()
            .ifPresent(
                m ->
                    m.increment(
                        EntityServiceImpl.class, "post_commit_side_effect_delete_failed", 1));
      }
    }

    if (nonDeletes.isEmpty()) {
      return;
    }

    Iterable<List<MCPItem>> iterable =
        () -> Iterators.partition(nonDeletes.iterator(), MCP_SIDE_EFFECT_KAFKA_BATCH_SIZE);
    StreamSupport.stream(iterable.spliterator(), false)
        .forEach(
            chunk -> {
              List<MCPItem> refreshMarkers =
                  chunk.stream()
                      .filter(EntityServiceImpl::isSemanticRefreshMarker)
                      .collect(Collectors.toList());
              List<MCPItem> others =
                  chunk.stream()
                      .filter(item -> !isSemanticRefreshMarker(item))
                      .collect(Collectors.toList());
              if (!others.isEmpty()) {
                // Built outside the try: a validator rejecting a side effect fails the call.
                final AspectsBatch batch = sideEffectBatch(opContext, others);
                // The source write is committed: a failed produce is logged and counted, and the
                // next chunks and the refresh markers still run, as for the deletes above.
                try {
                  long count = ingestProposalAsync(opContext, batch).count();
                  log.debug("Generated {} MCP SideEffects for async processing", count);
                } catch (RuntimeException e) {
                  if (causedByInterrupt(e)) {
                    Thread.currentThread().interrupt();
                    throw e;
                  }
                  // Each item of the chunk is named and counted: any of them may be lost, and
                  // nothing replays them.
                  log.error(
                      "Failed post-commit side-effect produce for a chunk of {} items, some or all"
                          + " not produced (urn aspect): {}: {}",
                      others.size(),
                      others.stream()
                          .map(item -> item.getUrn() + " " + item.getAspectName())
                          .collect(Collectors.joining(", ")),
                      e.getMessage(),
                      e);
                  opContext
                      .getMetricUtils()
                      .ifPresent(
                          m ->
                              m.increment(
                                  EntityServiceImpl.class,
                                  "post_commit_side_effect_produce_failed",
                                  others.size()));
                }
              }
              if (!refreshMarkers.isEmpty()) {
                if (synchronousSemanticApply) {
                  applySynchronousRefreshMarkers(opContext, refreshMarkers);
                } else {
                  produceRefreshMarkers(opContext, refreshMarkers);
                }
              }
            });
  }

  private static boolean causedByInterrupt(@Nonnull Throwable failure) {
    return Throwables.getCausalChain(failure).stream()
        .anyMatch(InterruptedException.class::isInstance);
  }

  /**
   * The only semanticContent MCP side effects are the refresh marker patches from {@code
   * SemanticRefreshSideEffect}; the aspect check is what identifies them here.
   */
  private static boolean isSemanticRefreshMarker(@Nonnull MCPItem item) {
    return SEMANTIC_CONTENT_ASPECT_NAME.equals(item.getAspectName());
  }

  @Nonnull
  private static AspectsBatch sideEffectBatch(
      @Nonnull OperationContext opContext, @Nonnull List<MCPItem> items) {
    return AspectsBatchImpl.builder()
        .items(items)
        .retrieverContext(opContext.getRetrieverContext())
        .build(opContext);
  }

  /**
   * Applies the refresh markers of a synchronous source write inside the request. Each marker is
   * ingested with the synchronous index header, which follows the existing synchronous write
   * convention: primary storage is written before the request returns, and the search write is not
   * refreshed or awaited. A failure in the primary write propagates.
   */
  private void applySynchronousRefreshMarkers(
      @Nonnull OperationContext opContext, @Nonnull List<MCPItem> markers) {
    final List<MCPItem> headered = new ArrayList<>(markers.size());
    for (MCPItem marker : markers) {
      headered.add(withSynchronousIndexHeader(opContext, marker));
    }
    ingestProposalSync(opContext, sideEffectBatch(opContext, headered)).count();
  }

  @Nonnull
  private static MCPItem withSynchronousIndexHeader(
      @Nonnull OperationContext opContext, @Nonnull MCPItem marker) {
    if (!(marker instanceof PatchItemImpl)) {
      throw new IllegalStateException(
          "Synchronous refresh marker for " + marker.getUrn() + " is not a patch item");
    }
    final MetadataChangeProposal mcp = marker.getMetadataChangeProposal();
    final StringMap headers = mcp.hasHeaders() ? new StringMap(mcp.getHeaders()) : new StringMap();
    headers.put(SYNC_INDEX_UPDATE_HEADER_NAME, Boolean.toString(true));
    mcp.setHeaders(headers);
    return PatchItemImpl.builder()
        .build(mcp, marker.getAuditStamp(), opContext.getEntityRegistry());
  }

  /**
   * Produces the refresh marker patches of one chunk. When the produce fails, each marker is
   * written synchronously on its own so a failure names the URN left unmarked. Without the marker
   * the profile stays not current; the source write fails so the caller sees that the marker is
   * missing.
   */
  private void produceRefreshMarkers(
      @Nonnull OperationContext opContext, @Nonnull List<MCPItem> markers) {
    try {
      ingestProposalAsync(opContext, sideEffectBatch(opContext, markers)).count();
      return;
    } catch (RuntimeException e) {
      log.warn(
          "Refresh marker produce failed for {} URN(s); writing each marker synchronously.",
          markers.size(),
          e);
    }
    List<String> unmarked = new ArrayList<>();
    for (MCPItem marker : markers) {
      opContext
          .getMetricUtils()
          .ifPresent(
              m -> m.increment(EntityServiceImpl.class, "semanticRefreshMarker.syncFallback", 1));
      try {
        ingestProposalSync(opContext, sideEffectBatch(opContext, List.of(marker))).count();
      } catch (RuntimeException e) {
        opContext
            .getMetricUtils()
            .ifPresent(
                m ->
                    m.increment(
                        EntityServiceImpl.class, "semanticRefreshMarker.syncFallbackFailed", 1));
        log.warn(
            "Refresh marker sync fallback failed for urn={}; the marker was not written. The"
                + " profile keeps its previous state until the next edit that changes a watched"
                + " path writes a new marker.",
            marker.getUrn(),
            e);
        unmarked.add(marker.getUrn().toString());
      }
    }
    if (!unmarked.isEmpty()) {
      throw new RuntimeException("Refresh marker could not be written for " + unmarked);
    }
  }

  /**
   * Checks whether there is an actual update to the aspect by applying the updateLambda If there is
   * an update, push the new version into the local DB. Otherwise, do not push the new version, but
   * just update the system metadata.
   *
   * @param inputBatch Collection of the following: an urn associated with the new aspect, name of
   *     the aspect being inserted, and a function to apply to the latest version of the aspect to
   *     get the updated version
   * @return Details about the new and old version of the aspect
   */
  @Nonnull
  private IngestAspectsResult ingestAspectsToLocalDB(
      @Nonnull OperationContext opContext,
      @Nonnull final AspectsBatch inputBatch,
      boolean overwrite) {

    return opContext.withSpan(
        "ingestAspectsToLocalDB",
        () -> {
          try {
            // Clear pending deletions at start of each request to ensure fresh state
            opContext.clearPendingDeletions();

            if (inputBatch.containsDuplicateAspects()) {
              log.warn("Batch contains duplicates: {}", inputBatch.duplicateAspects());
              opContext
                  .getMetricUtils()
                  .ifPresent(
                      metricUtils ->
                          metricUtils.increment(
                              EntityServiceImpl.class, "batch_with_duplicate", 1));
            }

            // Write gate: in scoped mode, serialize concurrent writers on the base URNs BEFORE the
            // transaction opens (off the DB connection with the Hazelcast backend), held across all
            // internal retries and released when the try-with-resources closes. No-op otherwise.
            // Parents only — derived aspects rely on CAS.
            final IngestAspectsResult result;
            try (EntityWriteLock.LockHandle writeGate =
                acquireWriteGate(opContext, writeGateKeys(inputBatch.getUrnAspectsMap()))) {
              result =
                  aspectDao
                      .runInTransactionWithRetry(
                          opContext,
                          (txContext) -> {
                            // Additive gate: our scoped/branch-keyed retry runs ONLY when both
                            // optimistic locking and scoped retry are enabled. Otherwise fall
                            // through
                            // to the full-batch path (the optimistic-locking base): each MCP is
                            // persisted via the throwing ingestAspectToLocalDB, and an
                            // OptimisticLockConflictException bubbles to runInTransactionWithRetry,
                            // which re-runs the whole batch. With OL off this else-branch is
                            // byte-identical to the legacy behavior.
                            if (aspectDao.isOptimisticLockingEnabled()
                                && aspectDao.isScopedRetryEnabled()) {
                              // Generate default aspects within the transaction (they are
                              // re-calculated
                              // on
                              // retry)
                              AspectsBatch batchWithDefaults =
                                  DefaultAspectsUtil.withAdditionalChanges(
                                      opContext, inputBatch, this, enableBrowseV2);

                              // First pass over the full batch: read latest -> compute versions ->
                              // run
                              // hooks -> CAS persist, collecting a per-MCP BatchWriteResult.
                              ScopedComputeResult attempt =
                                  computeAndPersistWithinTransaction(
                                      opContext,
                                      txContext,
                                      batchWithDefaults,
                                      overwrite,
                                      Set.of(),
                                      inputBatch.failsOnRejection());

                              // No changes, return (all no-ops / filtered) — unchanged fast path.
                              if (attempt.changeMCPs.isEmpty()) {
                                opContext
                                    .getMetricUtils()
                                    .ifPresent(
                                        metricUtils ->
                                            metricUtils.increment(
                                                EntityServiceImpl.class, "batch_empty", 1));
                                return TransactionResult.ingestAspectsRollback();
                              }

                              final List<UpdateAspectResult> upsertResults =
                                  new ArrayList<>(attempt.upsertResults);
                              final List<Pair<ChangeMCP, Set<AspectValidationException>>>
                                  failedUpsertResults =
                                      new ArrayList<>(attempt.failedUpsertResults);
                              Map<String, Map<String, SystemAspect>> updatedLatestAspects =
                                  attempt.updatedLatestAspects;

                              // Stage 2 — scoped (branch-keyed) retry. Gated on optimistic locking:
                              // when
                              // OL is off, ingestAspectToLocalDB never produces CONFLICT, so this
                              // branch
                              // is never entered and the legacy path stays byte-identical. On
                              // CONFLICT,
                              // recompute ONLY the conflicted URNs' branch (re-read the winner's
                              // row
                              // within this open READ_COMMITTED txn, re-run that URN's hooks,
                              // re-CAS)
                              // rather than regenerating and re-CAS-ing the whole batch.
                              if (aspectDao.isOptimisticLockingEnabled()
                                  && attempt.batchWriteResult.hasConflicts()) {
                                BatchWriteResult batchWriteResult = attempt.batchWriteResult;
                                Map<Pair<Urn, String>, Set<Urn>> derivedToParents =
                                    attempt.derivedToParents;

                                // (urn, aspect) pairs already committed in this transaction. A
                                // multi-aspect URN can have one aspect CONFLICT while a sibling
                                // already
                                // COMMITTED in the same pass; because the sub-batch is scoped by
                                // URN, that
                                // committed sibling would otherwise be re-persisted on retry. The
                                // version
                                // no-op guard does NOT catch it (withTraceId stamps a fresh traceId
                                // each
                                // pass, so systemMetadata differs and it looks like a real write) →
                                // duplicate UpdateAspectResult/MCL + a spurious extra version bump.
                                // Skipping already-committed keys avoids the double-commit; per-URN
                                // atomicity still holds because everything commits in one
                                // transaction.
                                //
                                // Both base and derived committed keys are held: on a branch retry
                                // the
                                // parent re-derives its children, and re-persisting an
                                // already-committed
                                // (urn,aspect) — whose content is typically unchanged — would emit
                                // a
                                // duplicate MCL / spurious version bump (the fresh traceId defeats
                                // the
                                // content no-op guard). KNOWN LIMITATION: in the exotic case where
                                // a
                                // re-derivation would change a derived child (e.g. a VersionSet
                                // whose
                                // previous-latest moved under a concurrent race), skipping it
                                // leaves the
                                // old derived row stale. Rare; documented; a content-aware skip is
                                // the
                                // future fix.
                                final Set<Pair<Urn, String>> committedKeys = new HashSet<>();
                                committedKeys.addAll(committedKeysOf(attempt.batchWriteResult));

                                // (urn, aspect) pairs already recorded as failed. Dedups failures
                                // across scoped-retry passes: a terminally validation-failing
                                // aspect
                                // on a URN whose sibling also conflicts is re-included in every
                                // URN-scoped retry sub-batch and re-fails each pass, so without
                                // this
                                // guard it would be dead-lettered once per pass on the consumer
                                // path.
                                // Seeded from the first pass's failures.
                                final Set<Pair<Urn, String>> seenFailedKeys =
                                    new HashSet<>(failedKeysOf(failedUpsertResults));

                                int scopedAttempt = 0;
                                while (batchWriteResult.hasConflicts()
                                    && scopedAttempt < SCOPED_RETRY_MAX_ATTEMPTS) {
                                  // Exact branch scoping: a conflict on any node (base or derived)
                                  // recomputes its whole branch — root + entire derived subtree —
                                  // regenerated together; unrelated branches are untouched.
                                  final Set<Urn> recomputeUrns =
                                      branchScopedRecompute(batchWriteResult, derivedToParents);
                                  if (recomputeUrns.isEmpty()) {
                                    break;
                                  }

                                  final int recomputeCount = recomputeUrns.size();
                                  opContext
                                      .getMetricUtils()
                                      .ifPresent(
                                          metricUtils -> {
                                            metricUtils.increment(
                                                EntityServiceImpl.class,
                                                "optimistic_lock_scoped_retry",
                                                1);
                                            metricUtils.increment(
                                                EntityServiceImpl.class,
                                                "optimistic_lock_scoped_retry_urns",
                                                recomputeCount);
                                          });

                                  // Re-run the conflicted URNs through the SAME compute path. Never
                                  // hand-roll per-item re-versioning: build a sub-batch from the
                                  // original
                                  // input items filtered to the recompute URNs and reuse
                                  // toUpsertBatchItems / incrementBatchVersion. Derived (Layer-2)
                                  // items
                                  // are intentionally dropped and re-derived from the freshly
                                  // re-read
                                  // base state on each pass. Already-committed sibling aspects are
                                  // skipped
                                  // inside the persist loop via committedKeys.
                                  final AspectsBatch subBatch =
                                      AspectsBatchImpl.builder()
                                          .items(
                                              filterItemsForRecompute(
                                                  batchWithDefaults.getItems(), recomputeUrns))
                                          .retrieverContext(batchWithDefaults.getRetrieverContext())
                                          .build(opContext);

                                  ScopedComputeResult retry =
                                      computeAndPersistWithinTransaction(
                                          opContext,
                                          txContext,
                                          subBatch,
                                          overwrite,
                                          committedKeys,
                                          inputBatch.failsOnRejection());

                                  // Committed URNs stay committed (they are not in the sub-batch);
                                  // only
                                  // the newly resolved results are spliced in.
                                  upsertResults.addAll(retry.upsertResults);
                                  appendNewFailedResults(
                                      failedUpsertResults,
                                      retry.failedUpsertResults,
                                      seenFailedKeys);
                                  updatedLatestAspects =
                                      AspectsBatch.merge(
                                          updatedLatestAspects, retry.updatedLatestAspects);
                                  committedKeys.addAll(committedKeysOf(retry.batchWriteResult));
                                  batchWriteResult = retry.batchWriteResult;
                                  derivedToParents = retry.derivedToParents;
                                  scopedAttempt++;
                                }

                                if (batchWriteResult.hasConflicts()) {
                                  // Scoped retries exhausted (rare — the pre-transaction write gate
                                  // serializes hot-key writers, so a URN rarely loses this many CAS
                                  // races
                                  // in one request). Deliberate fallback: throw once so the write
                                  // is
                                  // re-driven by the OUTER whole-batch retry with backoff and the
                                  // DB
                                  // connection released, and — on final failure — routed to the
                                  // existing
                                  // FMCP dead-letter path by the async ingest consumer. No
                                  // commitAndContinue
                                  // has run yet, so this rolls back the whole transaction cleanly
                                  // with no
                                  // torn per-URN write. We intentionally do NOT commit the good
                                  // branches +
                                  // DLQ only the unresolved ones here: that would require undoing
                                  // any
                                  // torn branch (parent CAS-written, derived still conflicting)
                                  // without a
                                  // savepoint, which isn't possible in one transaction. In Mode C
                                  // the gate serializes PARENTS, so an exhaustion here is almost
                                  // always a torn DERIVED case (the case that must roll the whole
                                  // txn back), so commit-good/DLQ-unresolved (design step 4/5) is a
                                  // Mode B (per-branch atomic commit unit) feature, not safe here.
                                  //
                                  // KNOWN LIMITATION (lock-across-backoff): this
                                  // throw propagates to the DAO's runInTransactionWithRetry, whose
                                  // outer retry sleeps (sleepBeforeRetry) between attempts WHILE
                                  // the
                                  // write gate acquired in ingestAspectsToLocalDB is still held,
                                  // blocking other writers on these URNs during the backoff. Not
                                  // fixed here: both candidate fixes carry untestable risk — (a)
                                  // commit-good/DLQ-unresolved is unsafe in Mode C (torn derived,
                                  // above); (b) releasing the gate around each outer-retry backoff
                                  // requires hoisting the retry loop out of the DAO into this
                                  // method
                                  // or passing the gate into the DAO to release around
                                  // sleepBeforeRetry — both perturb the shared retry path used by
                                  // the
                                  // OL-base and PL modes and cannot be validated without ITs.
                                  final Set<Urn> unresolved = batchWriteResult.conflictedUrns();
                                  final int attempts = scopedAttempt;
                                  opContext
                                      .getMetricUtils()
                                      .ifPresent(
                                          metricUtils ->
                                              metricUtils.increment(
                                                  EntityServiceImpl.class,
                                                  "optimistic_lock_scoped_retry_exhausted",
                                                  1));
                                  throw new OptimisticLockConflictException(
                                      "Optimistic lock conflict unresolved after "
                                          + attempts
                                          + " scoped retries for urns="
                                          + unresolved);
                                }
                              }

                              // Effectively-final view of the (possibly merged) latest-aspect map
                              // for the
                              // retention lambda below.
                              final Map<String, Map<String, SystemAspect>>
                                  finalUpdatedLatestAspects = updatedLatestAspects;

                              if (!upsertResults.isEmpty()) {
                                // commit upserts prior to retention or kafka send, if supported by
                                // impl
                                if (txContext != null) {
                                  try {
                                    txContext.commitAndContinue();
                                  } catch (RejectedExecutionException e) {
                                    log.warn(
                                        "Post-commit cache notification failed (executor terminated),"
                                            + " cache may serve stale data until TTL expiry",
                                        e);
                                    opContext
                                        .getMetricUtils()
                                        .ifPresent(
                                            metricUtils ->
                                                metricUtils.increment(
                                                    EntityServiceImpl.class,
                                                    "post_commit_notify_rejected",
                                                    1));
                                  } catch (EntityNotFoundException e) {
                                    if (e.getMessage() != null
                                        && e.getMessage().contains("No rows updated")) {
                                      log.warn(
                                          "Ignoring no rows updated condition for metadata update",
                                          e);
                                      opContext
                                          .getMetricUtils()
                                          .ifPresent(
                                              metricUtils ->
                                                  metricUtils.increment(
                                                      EntityServiceImpl.class,
                                                      "no_rows_updated",
                                                      1));
                                      return TransactionResult.rollback();
                                    }
                                    throw e;
                                  }
                                }

                                // Retention optimization and tx. In-tx retention runs ONLY when
                                // post-commit retention is OFF; when it is ON,
                                // applyRetentionPostCommit
                                // applies retention after commit. Gating here mirrors the legacy
                                // branch
                                // so the scoped path does not apply retention twice for the same
                                // upsert
                                // results.
                                if (!postCommitRetentionEnabled && retentionService != null) {
                                  opContext.withSpan(
                                      "retentionService",
                                      () -> {
                                        List<RetentionService.RetentionContext> retentionBatch =
                                            buildRetentionContexts(
                                                upsertResults, finalUpdatedLatestAspects);
                                        retentionService.applyRetentionWithPolicyDefaults(
                                            opContext, retentionBatch);
                                      },
                                      BATCH_SIZE_ATTR,
                                      String.valueOf(upsertResults.size()));
                                } else if (!postCommitRetentionEnabled) {
                                  log.warn("Retention service is missing!");
                                }
                              } else {
                                opContext
                                    .getMetricUtils()
                                    .ifPresent(
                                        metricUtils ->
                                            metricUtils.increment(
                                                EntityServiceImpl.class,
                                                "batch_empty_transaction",
                                                1));
                                // This includes no-op batches. i.e. patch removing non-existent
                                // items
                                log.debug("Empty transaction detected");
                                if (txContext != null) {
                                  txContext.rollback();
                                }
                              }

                              // Force flush span processing for DUE Exports
                              Optional.ofNullable(opContext.getSystemTelemetryContext())
                                  .map(SystemTelemetryContext::getUsageSpanExporter)
                                  .ifPresent(SpanProcessor::forceFlush);

                              return TransactionResult.of(
                                  IngestAspectsResult.builder()
                                      .updateAspectResults(upsertResults)
                                      .failedUpdateAspectResults(failedUpsertResults)
                                      .build());
                            } else {
                              // Full-batch retry path (optimistic-locking base + legacy). Restored
                              // verbatim from the pre-scoped persist loop: each successful
                              // ChangeMCP is
                              // persisted via the throwing ingestAspectToLocalDB. On the OL path a
                              // CONFLICT throws OptimisticLockConflictException, which propagates
                              // to
                              // runInTransactionWithRetry to re-run the whole batch; with OL off
                              // this is
                              // byte-identical to the legacy path.
                              AspectsBatch batchWithDefaults =
                                  DefaultAspectsUtil.withAdditionalChanges(
                                      opContext, inputBatch, this, enableBrowseV2);

                              final Map<String, Set<String>> urnAspects =
                                  batchWithDefaults.getUrnAspectsMap();

                              // Opt-in per-(urn, aspect) write serialization (Postgres advisory
                              // lock), taken before any row locks so this write serializes against
                              // a
                              // concurrent hard-delete. Skipped when the pre-transaction write gate
                              // is engaged — the gate already serializes the same (urn, aspect)
                              // keys
                              // off-connection, so the advisory would be a redundant round trip.
                              if (!writeGateEngaged()) {
                                aspectDao.lockAspectsForWrite(opContext, urnAspects);
                              }

                              // Write-intent read: pin primary. The DAO uses SELECT FOR UPDATE in
                              // legacy mode and skips the row lock in optimistic mode, where CAS
                              // detects concurrent changes.
                              final Map<String, Map<String, SystemAspect>> batchAspects =
                                  aspectDao.getLatestAspects(opContext, urnAspects, true);
                              final Map<String, Map<String, SystemAspect>> updatedLatestAspects;

                              // read #2 (potentially)
                              final Map<String, Map<String, Long>> nextVersions =
                                  EntityUtils.calculateNextVersions(
                                      opContext, txContext, aspectDao, batchAspects, urnAspects);

                              // 1. Convert patches to full upserts
                              // 2. Run any entity/aspect level hooks
                              Pair<Map<String, Set<String>>, List<ChangeMCP>> updatedItems =
                                  batchWithDefaults.toUpsertBatchItems(
                                      opContext,
                                      batchAspects,
                                      nextVersions,
                                      (changeMCP, systemAspect) ->
                                          applyUpsert(
                                              changeMCP,
                                              systemAspect,
                                              aspectDao.getSystemAspectValidators(),
                                              aspectDao.getValidationConfig(),
                                              opContext,
                                              semanticNoOpComparator));

                              // Fetch additional information if needed
                              final List<ChangeMCP> changeMCPs;

                              if (!updatedItems.getFirst().isEmpty()) {
                                // These items are new items from side effects
                                Map<String, Set<String>> sideEffects = updatedItems.getFirst();

                                final Map<String, Map<String, Long>> updatedNextVersions;

                                Map<String, Map<String, SystemAspect>> newLatestAspects =
                                    aspectDao.getLatestAspects(opContext, sideEffects, true);

                                // merge
                                updatedLatestAspects =
                                    AspectsBatch.merge(batchAspects, newLatestAspects);

                                Map<String, Map<String, Long>> newNextVersions =
                                    EntityUtils.calculateNextVersions(
                                        opContext,
                                        txContext,
                                        aspectDao,
                                        updatedLatestAspects,
                                        updatedItems.getFirst());
                                // merge
                                updatedNextVersions =
                                    AspectsBatch.merge(nextVersions, newNextVersions);

                                changeMCPs =
                                    updatedItems.getSecond().stream()
                                        .peek(
                                            changeMCP -> {
                                              // Add previous version to each side-effect
                                              if (sideEffects
                                                  .getOrDefault(
                                                      changeMCP.getUrn().toString(),
                                                      Collections.emptySet())
                                                  .contains(changeMCP.getAspectName())) {

                                                AspectsBatch.incrementBatchVersion(
                                                    changeMCP,
                                                    updatedLatestAspects,
                                                    updatedNextVersions,
                                                    (mcp, sysAspect) ->
                                                        applyUpsert(
                                                            mcp,
                                                            sysAspect,
                                                            aspectDao.getSystemAspectValidators(),
                                                            aspectDao.getValidationConfig(),
                                                            opContext,
                                                            semanticNoOpComparator));
                                              }
                                            })
                                        .collect(Collectors.toList());
                              } else {
                                changeMCPs = updatedItems.getSecond();
                                updatedLatestAspects = batchAspects;
                              }

                              // No changes, return
                              if (changeMCPs.isEmpty()) {
                                opContext
                                    .getMetricUtils()
                                    .ifPresent(
                                        metricUtils ->
                                            metricUtils.increment(
                                                EntityServiceImpl.class, "batch_empty", 1));
                                return TransactionResult.ingestAspectsRollback();
                              }

                              // do final pre-commit checks with previous aspect value
                              ValidationExceptionCollection exceptions =
                                  AspectsBatch.validatePreCommit(
                                      primaryRead(opContext),
                                      changeMCPs,
                                      opContext.getRetrieverContext(),
                                      opContext);

                              List<Pair<ChangeMCP, Set<AspectValidationException>>>
                                  failedUpsertResults = new ArrayList<>();
                              if (exceptions.hasFatalExceptions()) {
                                // IF this is a client request/API request, or a batch that fails
                                // on rejection, we fail the `transaction batch`
                                if (opContext.getRequestContext() != null
                                    || inputBatch.failsOnRejection()) {
                                  opContext
                                      .getMetricUtils()
                                      .ifPresent(
                                          metricUtils ->
                                              metricUtils.increment(
                                                  EntityServiceImpl.class,
                                                  "batch_request_validation_exception",
                                                  1));
                                  collectMetrics(
                                      opContext.getMetricUtils().orElse(null), exceptions);
                                  throw new ValidationException(exceptions);
                                }

                                opContext
                                    .getMetricUtils()
                                    .ifPresent(
                                        metricUtils ->
                                            metricUtils.increment(
                                                EntityServiceImpl.class,
                                                "batch_consumer_validation_exception",
                                                1));
                                log.error(
                                    "mce-consumer batch exceptions: {}",
                                    collectMetrics(
                                        opContext.getMetricUtils().orElse(null), exceptions));
                                failedUpsertResults =
                                    exceptions
                                        .streamExceptions(changeMCPs.stream())
                                        .map(
                                            writeItem ->
                                                Pair.of(
                                                    writeItem,
                                                    exceptions.get(
                                                        Pair.of(
                                                            writeItem.getUrn(),
                                                            writeItem.getAspectName()))))
                                        .collect(Collectors.toList());
                              }

                              // Database Upsert successfully validated results
                              if (log.isDebugEnabled()) {
                                log.debug(
                                    "Ingesting aspects batch to database: {}",
                                    AspectsBatch.toAbbreviatedString(changeMCPs, 2048));
                              }

                              final Map<Pair<String, String>, Integer> maxVersionsToKeep =
                                  resolveMaxVersionsToKeep(
                                      opContext, exceptions.streamSuccessful(changeMCPs.stream()));

                              List<UpdateAspectResult> upsertResults =
                                  exceptions
                                      .streamSuccessful(changeMCPs.stream())
                                      .map(
                                          writeItem -> {

                                            /*
                                              Latest aspect after possible in-memory mutation
                                            */
                                            final SystemAspect latestAspect =
                                                updatedLatestAspects
                                                    .getOrDefault(
                                                        writeItem.getUrn().toString(), Map.of())
                                                    .get(writeItem.getAspectName());

                                            // eliminate unneeded writes within a batch if the
                                            // latest
                                            // aspect
                                            // doesn't match this ChangeMCP
                                            if (isObsoleteWrite(latestAspect, writeItem)) {
                                              log.debug(
                                                  "Skipping obsolete write: urn: {} aspect: {} version: {}",
                                                  writeItem.getUrn(),
                                                  writeItem.getAspectName(),
                                                  writeItem.getSystemMetadata().getVersion());
                                              return null;
                                            }

                                            /*
                                              This condition is specifically for an older conditional write ingestAspectIfNotPresent()
                                              overwrite is always true otherwise
                                            */
                                            if (overwrite
                                                || latestAspect == null
                                                || latestAspect.getDatabaseAspect().isEmpty()) {
                                              try {
                                                return Optional.ofNullable(
                                                        ingestAspectToLocalDB(
                                                            opContext,
                                                            txContext,
                                                            writeItem,
                                                            latestAspect,
                                                            maxVersionsToKeep.get(
                                                                retentionKey(writeItem))))
                                                    .map(
                                                        optResult ->
                                                            optResult.toBuilder()
                                                                .request(writeItem)
                                                                .build())
                                                    .orElse(null);
                                              } catch (
                                                  com.linkedin.metadata.entity.validation
                                                          .AspectSizeExceededException
                                                      e) {
                                                // Convert to AspectValidationException for
                                                // uniform
                                                // batch handling
                                                AspectValidationException validationException =
                                                    AspectValidationException.forItem(
                                                        writeItem,
                                                        String.format(
                                                            "Aspect size validation failed at %s: %d bytes exceeds threshold of %d bytes",
                                                            e.getValidationPoint(),
                                                            e.getActualSize(),
                                                            e.getThreshold()),
                                                        e);

                                                // API requests and batches that fail on
                                                // rejection: fail entire batch immediately
                                                // Kafka consumers: collect exception and continue
                                                if (opContext.getRequestContext() != null
                                                    || inputBatch.failsOnRejection()) {
                                                  ValidationExceptionCollection sizeExceptions =
                                                      ValidationExceptionCollection.newCollection();
                                                  sizeExceptions.addException(validationException);
                                                  throw new ValidationException(sizeExceptions);
                                                } else {
                                                  exceptions.addException(validationException);
                                                  return null; // Exclude from successful results
                                                }
                                              }
                                            }

                                            return null;
                                          })
                                      .filter(Objects::nonNull)
                                      .collect(Collectors.toList());

                              if (!upsertResults.isEmpty()) {
                                // commit upserts prior to retention or kafka send, if supported
                                // by impl
                                if (txContext != null) {
                                  try {
                                    txContext.commitAndContinue();
                                  } catch (RejectedExecutionException e) {
                                    log.warn(
                                        "Post-commit cache notification failed (executor terminated),"
                                            + " cache may serve stale data until TTL expiry",
                                        e);
                                    opContext
                                        .getMetricUtils()
                                        .ifPresent(
                                            metricUtils ->
                                                metricUtils.increment(
                                                    EntityServiceImpl.class,
                                                    "post_commit_notify_rejected",
                                                    1));
                                  } catch (EntityNotFoundException e) {
                                    if (e.getMessage() != null
                                        && e.getMessage().contains("No rows updated")) {
                                      log.warn(
                                          "Ignoring no rows updated condition for metadata update",
                                          e);
                                      opContext
                                          .getMetricUtils()
                                          .ifPresent(
                                              metricUtils ->
                                                  metricUtils.increment(
                                                      EntityServiceImpl.class,
                                                      "no_rows_updated",
                                                      1));
                                      return TransactionResult.rollback();
                                    }
                                    throw e;
                                  }
                                }

                                // Retention optimization and tx (legacy path when flag OFF)
                                if (!postCommitRetentionEnabled && retentionService != null) {
                                  opContext.withSpan(
                                      "retentionService",
                                      () -> {
                                        List<RetentionService.RetentionContext> retentionBatch =
                                            buildRetentionContexts(
                                                upsertResults, updatedLatestAspects);
                                        retentionService.applyRetentionWithPolicyDefaults(
                                            opContext, retentionBatch);
                                      },
                                      BATCH_SIZE_ATTR,
                                      String.valueOf(upsertResults.size()));
                                } else if (!postCommitRetentionEnabled) {
                                  log.warn("Retention service is missing!");
                                }
                              } else {
                                opContext
                                    .getMetricUtils()
                                    .ifPresent(
                                        metricUtils ->
                                            metricUtils.increment(
                                                EntityServiceImpl.class,
                                                "batch_empty_transaction",
                                                1));
                                // This includes no-op batches. i.e. patch removing non-existent
                                // items
                                log.debug("Empty transaction detected");
                                if (txContext != null) {
                                  txContext.rollback();
                                }
                              }

                              // Force flush span processing for DUE Exports
                              Optional.ofNullable(opContext.getSystemTelemetryContext())
                                  .map(SystemTelemetryContext::getUsageSpanExporter)
                                  .ifPresent(SpanProcessor::forceFlush);

                              return TransactionResult.of(
                                  IngestAspectsResult.builder()
                                      .updateAspectResults(upsertResults)
                                      .failedUpdateAspectResults(failedUpsertResults)
                                      .build());
                            }
                          },
                          inputBatch,
                          ebeanMaxTransactionRetry)
                      .stream()
                      .reduce(IngestAspectsResult.EMPTY, IngestAspectsResult::combine);
            }

            return result;
          } finally {
            // Process pending deletions whether transaction succeeded or failed.
            // For DELETE remediation, this is where actual deletion happens.
            // Must run in finally block to ensure deletions are processed even when
            // validation failures occur.
            List<Object> pendingDeletionsRaw = opContext.getPendingDeletions();
            if (!pendingDeletionsRaw.isEmpty()) {
              // Cast to AspectDeletionRequest - all objects added by validators should be of this
              // type
              List<AspectDeletionRequest> pendingDeletions =
                  pendingDeletionsRaw.stream()
                      .filter(obj -> obj instanceof AspectDeletionRequest)
                      .map(obj -> (AspectDeletionRequest) obj)
                      .collect(java.util.stream.Collectors.toList());
              if (!pendingDeletions.isEmpty()) {
                processPendingDeletions(opContext, pendingDeletions);
              }
            }

            // Always cleanup pending deletions to ensure fresh state for next operation
            opContext.clearPendingDeletions();
          }
        },
        BATCH_SIZE_ATTR,
        String.valueOf(inputBatch.getItems().size()),
        MetricUtils.DROPWIZARD_NAME,
        MetricUtils.name(this.getClass(), "ingestAspectsToLocalDB"));
  }

  /**
   * Processes pending aspect deletions collected during validation.
   *
   * <p>Called after database transaction commits to execute proper EntityService-level deletions
   * for oversized aspects. Ensures all side effects are handled: database deletion, Elasticsearch
   * index updates, graph edge cleanup, and consumer hook invocation.
   *
   * @param opContext operation context
   * @param deletions list of deletion requests collected during validation
   */
  private void processPendingDeletions(
      @Nonnull OperationContext opContext, @Nonnull List<AspectDeletionRequest> deletions) {

    for (AspectDeletionRequest deletion : deletions) {
      try {
        log.warn(
            "Executing system-level deletion for oversized aspect: urn={}, aspect={}, validationPoint={}, size={} bytes, threshold={} bytes",
            deletion.getUrn(),
            deletion.getAspectName(),
            deletion.getValidationPoint(),
            deletion.getAspectSize(),
            deletion.getThreshold());

        // Create new OperationContext with remediation deletion flag set
        // This prevents circular validation when deleting oversized aspects
        OperationContext remediationContext =
            opContext.toBuilder()
                .validationContext(
                    opContext.getValidationContext().toBuilder()
                        .isRemediationDeletion(true)
                        .build())
                .build(opContext.getSessionActorContext(), false);

        // Call proper deletion through EntityService
        // This handles all side effects: ES indices, graph edges, consumer hooks, system metadata
        this.deleteAspect(
            remediationContext,
            deletion.getUrn().toString(),
            deletion.getAspectName(),
            Map.of(),
            false);

        // Emit success metric
        if (metricUtils != null) {
          metricUtils.incrementMicrometer("aspectSizeValidation.remediationDeletion.success", 1);
        }

      } catch (Exception e) {
        log.error(
            "Failed to delete oversized aspect: urn={}, aspect={}",
            deletion.getUrn(),
            deletion.getAspectName(),
            e);

        // Emit failure metric
        if (metricUtils != null) {
          metricUtils.incrementMicrometer("aspectSizeValidation.remediationDeletion.failure", 1);
        }

        // Don't throw - continue with other deletions
        // The oversized aspect will remain in database and continue to trigger validation
      }
    }
  }

  public MCLEmitResult produceMCLAsync(@Nonnull OperationContext opContext, MetadataChangeLog mcl) {
    List<MCLEmitResult> mclResults = produceMCLAsync(opContext, List.of(mcl));
    // On failure, a Runtime exception is thrown.
    return mclResults.get(0);
  }

  @Nonnull
  public List<MCLEmitResult> produceMCLAsync(
      @Nonnull OperationContext opContext, List<MetadataChangeLog> mcls) {

    return opContext.withSpan(
        "produceMCLAsync",
        () -> {
          List<MCLEmitResult> mclResults = conditionallyProduceMCLAsync(opContext, mcls);

          // This is now a common function and called from timeseries MCLs as well as versioned
          // MCLs. postCommitSideEffects are not applicable for timeseries MCLs. Calling this
          // here also enables  side effects to be executed for messages that were published
          // even if a failure interrupts the flow.
          processPostCommitMCLSideEffects(
              opContext,
              mclResults.stream()
                  .filter(
                      result -> result.getMclFuture() != null) // Only those that actually got sent
                  .filter(
                      result -> { // only versioned MCLs
                        MetadataChangeLog mcl = result.getMetadataChangeLog();
                        if (!handling()
                            .toleratesUnknown(
                                opContext.getEntityRegistry(),
                                mcl.getEntityType(),
                                mcl.getAspectName())) {
                          // Strict handling throws for an unknown entity type, as before.
                          return !handling()
                              .entitySpecForData(opContext.getEntityRegistry(), mcl.getEntityType())
                              .orElseThrow()
                              .getAspectSpec(mcl.getAspectName())
                              .isTimeseries();
                        }
                        return handling()
                            .aspectSpecForData(
                                opContext.getEntityRegistry(),
                                mcl.getEntityType(),
                                mcl.getAspectName())
                            .map(spec -> !spec.isTimeseries())
                            .orElse(false);
                      })
                  .map(MCLEmitResult::getMetadataChangeLog)
                  .collect(Collectors.toList()));
          // join futures messages, capture error state
          List<MCLEmitResult> failedMCLs =
              mclResults.stream()
                  .filter(result -> result.isEmitted() && !result.isProduced())
                  .collect(Collectors.toList());

          if (!failedMCLs.isEmpty()) {
            log.error(
                "Failed to produce MCLs: {}",
                failedMCLs.stream()
                    .map(
                        result -> {
                          MetadataChangeLog mcl = result.getMetadataChangeLog();
                          return mcl.getEntityUrn() + "/" + mcl.getAspectName();
                        })
                    .collect(Collectors.toList()));
            // TODO restoreIndices?
            throw new RuntimeException("Failed to produce MCLs");
          }

          return mclResults;
        },
        BATCH_SIZE_ATTR,
        String.valueOf(mcls.size()));
  }

  /**
   * Ingests (inserts) a new version of an entity aspect & emits a {@link
   * com.linkedin.mxe.MetadataAuditEvent}.
   *
   * <p>This method runs a read -> write atomically in a single transaction, this is to prevent
   * multiple IDs from being created.
   *
   * <p>Note that in general, this should not be used externally. It is currently serving upgrade
   * scripts and is as such public.
   *
   * @param urn an urn associated with the new aspect
   * @param aspectName name of the aspect being inserted
   * @param newValue value of the aspect being inserted
   * @param auditStamp an {@link AuditStamp} containing metadata about the writer & current time
   * @param systemMetadata
   * @return the {@link RecordTemplate} representation of the written aspect object
   * @deprecated See Conditional Write ChangeType CREATE
   */
  @Nullable
  @Override
  @Deprecated
  public RecordTemplate ingestAspectIfNotPresent(
      @Nonnull OperationContext opContext,
      @Nonnull Urn urn,
      @Nonnull String aspectName,
      @Nonnull RecordTemplate newValue,
      @Nonnull AuditStamp auditStamp,
      @Nonnull SystemMetadata systemMetadata) {
    log.debug(
        "Invoked ingestAspectIfNotPresent with urn: {}, aspectName: {}, newValue: {}",
        urn,
        aspectName,
        newValue);

    AspectsBatchImpl aspectsBatch =
        AspectsBatchImpl.builder()
            .one(
                ChangeItemImpl.builder()
                    .urn(urn)
                    .aspectName(aspectName)
                    .recordTemplate(newValue)
                    .systemMetadata(systemMetadata)
                    .auditStamp(auditStamp)
                    .build(opContext.getAspectRetriever()),
                opContext.getRetrieverContext())
            .build(opContext);
    List<UpdateAspectResult> ingested = ingestAspects(opContext, aspectsBatch, true, false);

    return ingested.stream().findFirst().map(UpdateAspectResult::getNewValue).orElse(null);
  }

  /**
   * Wrapper around batch method for single item
   *
   * @param proposal the proposal
   * @param auditStamp an audit stamp representing the time and actor proposing the change
   * @param async a flag to control whether we commit to primary store or just write to proposal log
   *     before returning
   * @return an {@link IngestResult} containing the results
   */
  @Override
  public IngestResult ingestProposal(
      @Nonnull OperationContext opContext,
      MetadataChangeProposal proposal,
      AuditStamp auditStamp,
      final boolean async) {
    return ingestProposal(
            opContext,
            AspectsBatchImpl.builder()
                .mcps(List.of(proposal), auditStamp, opContext.getRetrieverContext())
                .build(opContext),
            async)
        .stream()
        .findFirst()
        .orElse(null);
  }

  /**
   * Ingest a new {@link MetadataChangeProposal}. Note that this method does NOT include any
   * additional aspects or do any enrichment, instead it changes only those which are provided
   * inside the metadata change proposal.
   *
   * <p>Do not use this method directly for creating new entities, as it DOES NOT create an Entity
   * Key aspect in the DB. Instead, use an Entity Client.
   *
   * @param aspectsBatch the proposals to ingest
   * @param async a flag to control whether we commit to primary store or just write to proposal log
   *     before returning
   * @return an {@link IngestResult} containing the results
   */
  @Override
  public List<IngestResult> ingestProposal(
      @Nonnull OperationContext opContext, AspectsBatch aspectsBatch, final boolean async) {
    // Apply MCP observers (pre-transaction metrics collection, external actions).
    // Only on sync path — async MCPs come back via MCE consumer with async=false.
    if (!async) {
      // Stamp emitModeMarker=sync (the marker already published by acryl-datahub's REST
      // emitter, see Constants.EMIT_MODE_MARKER_KEY) so downstream consumers (MCL ->
      // platform events -> propagation workers) can preserve the sync QoS of derived
      // writes. Only for
      // externally-originated requests (RESTLI/OPENAPI/GRAPHQL): the MCE consumer
      // re-enters this sync path with the system operation context (no request
      // context), and stamping there would mislabel async-origin writes as sync.
      if (isSyncIngestStampingEnabled() && opContext.getRequestContext() != null) {
        stampSyncIngest(aspectsBatch);
      }
      try {
        aspectsBatch.applyMCPObservers(aspectsBatch.getItems());
      } catch (VirtualMachineError e) {
        throw e;
      } catch (Throwable t) {
        // Outermost guard around the observer call site. Inner layers in MCPObserver.apply and
        // AspectsBatch.applyMCPObservers already isolate per-observer failures; anything that
        // leaks here is a non-observer bug (batch wiring, retriever context) — log it as such
        // rather than as an observer failure so it doesn't get triaged to the wrong owner.
        log.warn("MCP observer call site failed; ingest continuing", t);
      }
    }
    final AspectsBatch batch =
        DefaultAspectsUtil.withoutGuardedWritesToEntitiesCreatedByTimeseries(
            opContext, aspectsBatch, this);
    Stream<IngestResult> timeseriesIngestResults =
        ingestTimeseriesProposal(opContext, batch, async);
    Stream<IngestResult> nonTimeseriesIngestResults =
        async ? ingestProposalAsync(opContext, batch) : ingestProposalSync(opContext, batch);

    return Stream.concat(nonTimeseriesIngestResults, timeseriesIngestResults)
        .collect(Collectors.toList());
  }

  /**
   * Timeseries is pass through to MCL, no MCP
   *
   * @param aspectsBatch timeseries upserts batch
   * @return returns ingest proposal result, however was never in the MCP topic
   */
  @VisibleForTesting
  Stream<IngestResult> ingestTimeseriesProposal(
      @Nonnull OperationContext opContext, AspectsBatch aspectsBatch, final boolean async) {

    List<? extends BatchItem> unsupported =
        aspectsBatch.getItems().stream()
            .filter(
                item ->
                    item.getAspectSpec() != null
                        && item.getAspectSpec().isTimeseries()
                        && item.getChangeType() != ChangeType.UPSERT)
            .collect(Collectors.toList());
    if (!unsupported.isEmpty()) {
      throw new IllegalArgumentException(
          "ChangeType not supported: "
              + unsupported.stream().map(BatchItem::getChangeType).collect(Collectors.toSet()));
    }

    return opContext.withSpan(
        "ingestTimeseriesProposal",
        () -> {
          // Handle throttling
          APIThrottle.evaluate(opContext, new HashSet<>(throttleEvents.values()), true);

          // Create default non-timeseries aspects for timeseries aspects
          List<MCPItem> timeseriesKeyAspects =
              aspectsBatch.getMCPItems().stream()
                  .filter(
                      item -> item.getAspectSpec() != null && item.getAspectSpec().isTimeseries())
                  .map(
                      item ->
                          ChangeItemImpl.builder()
                              .urn(item.getUrn())
                              .aspectName(item.getEntitySpec().getKeyAspectName())
                              .changeType(ChangeType.UPSERT)
                              .entitySpec(item.getEntitySpec())
                              .aspectSpec(item.getEntitySpec().getKeyAspectSpec())
                              .auditStamp(item.getAuditStamp())
                              .systemMetadata(item.getSystemMetadata())
                              .recordTemplate(
                                  EntityApiUtils.buildKeyAspect(
                                      opContext.getEntityRegistry(), item.getUrn()))
                              .build(opContext.getAspectRetriever()))
                  .collect(Collectors.toList());

          if (async) {
            ingestProposalAsync(
                opContext,
                AspectsBatchImpl.builder()
                    .retrieverContext(aspectsBatch.getRetrieverContext())
                    .items(timeseriesKeyAspects)
                    .build(opContext));
          } else {
            ingestProposalSync(
                opContext,
                AspectsBatchImpl.builder()
                    .retrieverContext(aspectsBatch.getRetrieverContext())
                    .items(timeseriesKeyAspects)
                    .build(opContext));
          }

          // Emit timeseries MCLs
          List<Pair<MCPItem, MetadataChangeLog>> timeseriesMCLs =
              aspectsBatch.getItems().stream()
                  .filter(
                      item -> item.getAspectSpec() != null && item.getAspectSpec().isTimeseries())
                  .map(item -> (MCPItem) item)
                  .map(
                      item ->
                          Pair.of(
                              item,
                              constructMCL(
                                  item.getMetadataChangeProposal(),
                                  urnToEntityName(item.getUrn()),
                                  item.getUrn(),
                                  item.getAspectSpec().getName(),
                                  item.getAuditStamp(),
                                  item.getRecordTemplate(),
                                  item.getSystemMetadata(),
                                  null,
                                  null)))
                  .collect(Collectors.toList());

          List<Pair<MCPItem, MCLEmitResult>> timeseriesResults =
              timeseriesMCLs.stream()
                  .map(
                      pair ->
                          Pair.of(pair.getFirst(), produceMCLAsync(opContext, pair.getSecond())))
                  .collect(Collectors.toList());

          return timeseriesResults.stream()
              .filter(pair -> pair.getSecond().isEmitted())
              .map(
                  pair -> {
                    MCPItem item = pair.getFirst();
                    MCLEmitResult mclEmitResult = pair.getSecond();
                    return IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .result(
                            UpdateAspectResult.builder()
                                .urn(item.getUrn())
                                .newValue(item.getRecordTemplate())
                                .auditStamp(item.getAuditStamp())
                                .newSystemMetadata(item.getSystemMetadata())
                                .build())
                        .publishedMCL(mclEmitResult.isEmitted())
                        .processedMCL(mclEmitResult.isProcessedMCL())
                        .build();
                  });
        },
        "async",
        String.valueOf(async),
        BATCH_SIZE_ATTR,
        String.valueOf(aspectsBatch.getItems().size()));
  }

  /**
   * For async ingestion of non-timeseries, any change type
   *
   * @param aspectsBatch non-timeseries ingest aspects
   * @return produced items to the MCP topic
   */
  @VisibleForTesting
  Stream<IngestResult> ingestProposalAsync(OperationContext opContext, AspectsBatch aspectsBatch) {
    return opContext.withSpan(
        "ingestProposalAsync",
        () -> {
          List<? extends MCPItem> nonTimeseries =
              aspectsBatch.getMCPItems().stream()
                  .filter(
                      item -> item.getAspectSpec() == null || !item.getAspectSpec().isTimeseries())
                  .collect(Collectors.toList());

          List<Future<?>> futures =
              nonTimeseries.stream()
                  .map(
                      item -> {
                        // When async is turned on, we write to proposal log and return without
                        // waiting
                        return producer.produceMetadataChangeProposal(
                            opContext, item.getUrn(), item);
                      })
                  .filter(Objects::nonNull)
                  .collect(Collectors.toList());

          futures.forEach(
              f -> {
                try {
                  f.get();
                } catch (InterruptedException | ExecutionException e) {
                  throw new RuntimeException(e);
                }
              });

          return nonTimeseries.stream()
              .map(
                  item ->
                      IngestResult.<MCPItem>builder()
                          .urn(item.getUrn())
                          .request(item)
                          .publishedMCP(true)
                          .build());
        },
        BATCH_SIZE_ATTR,
        String.valueOf(aspectsBatch.getItems().size()));
  }

  @VisibleForTesting
  boolean isSyncIngestStampingEnabled() {
    return syncIngestStampingEnabled;
  }

  @VisibleForTesting
  boolean isEntitySnapshottingEnabled() {
    return entitySnapshotting;
  }

  /**
   * Stamps {@code emitModeMarker=sync} into each item's system metadata. The marker lands in the
   * DURABLY STORED aspect system metadata, not only the emitted MCL — intentionally: it leaves an
   * auditable record of sync-origin writes, and matches the long-running fork deployment of this
   * feature. The marker is only ever interpreted on the MCL → platform-event relay
   * (PlatformEventGeneratorHook), which is itself gated by the same flag; a stored marker echoed
   * back in a future MCP's systemMetadata is at most a sync-routing hint to consumers that honor
   * it, never a correctness input.
   */
  @VisibleForTesting
  static void stampSyncIngest(@Nonnull final AspectsBatch aspectsBatch) {
    aspectsBatch
        .getItems()
        .forEach(
            item -> {
              SystemMetadata systemMetadata = item.getSystemMetadata();
              if (systemMetadata != null) {
                if (systemMetadata.getProperties() == null) {
                  systemMetadata.setProperties(new StringMap());
                }
                systemMetadata
                    .getProperties()
                    .put(Constants.EMIT_MODE_MARKER_KEY, Constants.EMIT_MODE_MARKER_SYNC);
              }
            });
  }

  Stream<IngestResult> ingestProposalSync(
      @Nonnull OperationContext opContext, AspectsBatch aspectsBatch) {

    return opContext.withSpan(
        "ingestProposalSync",
        () -> {
          AspectsBatchImpl nonTimeseries =
              AspectsBatchImpl.builder()
                  .retrieverContext(aspectsBatch.getRetrieverContext())
                  .items(
                      aspectsBatch.getItems().stream()
                          .filter(item -> !item.getAspectSpec().isTimeseries())
                          .collect(Collectors.toList()))
                  // Items here are a strict subset of aspectsBatch, which should have
                  // already been validated during the original AspectBatch construction
                  .failsOnRejection(aspectsBatch.failsOnRejection())
                  .buildWithoutValidation();

          List<? extends MCPItem> unsupported =
              nonTimeseries.getMCPItems().stream()
                  .filter(
                      item ->
                          !MCPItem.isValidChangeType(item.getChangeType(), item.getAspectSpec()))
                  .collect(Collectors.toList());
          if (!unsupported.isEmpty()) {
            throw new IllegalArgumentException(
                "ChangeType not supported: "
                    + unsupported.stream()
                        .map(item -> item.getChangeType())
                        .collect(Collectors.toSet()));
          }

          List<UpdateAspectResult> upsertResults =
              ingestAspects(opContext, nonTimeseries, true, true);

          return upsertResults.stream()
              .map(
                  result -> {
                    ChangeMCP item = result.getRequest();

                    return IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .result(result)
                        .publishedMCL(result.getMclFuture() != null)
                        .sqlCommitted(true)
                        .isUpdate(result.getOldValue() != null)
                        .build();
                  });
        },
        BATCH_SIZE_ATTR,
        String.valueOf(aspectsBatch.getItems().size()));
  }

  @Override
  public String batchApplyRetention(
      @Nonnull OperationContext opContext,
      Integer start,
      Integer count,
      Integer attemptWithVersion,
      String aspectName,
      String urn) {
    BulkApplyRetentionArgs args = new BulkApplyRetentionArgs();
    if (start == null) {
      start = 0;
    }
    args.start = start;
    if (count == null) {
      count = 100;
    }
    args.count = count;
    if (attemptWithVersion == null) {
      attemptWithVersion = 21;
    }
    args.attemptWithVersion = attemptWithVersion;
    args.aspectName = aspectName;
    args.urn = urn;
    args.opContext = opContext;
    BulkApplyRetentionResult result = retentionService.batchApplyRetentionEntities(args);
    return result.toString();
  }

  /**
   * Whether this write's search index update runs inline in the request: a UI write with UI hooks
   * enabled, or a write carrying the synchronous index header.
   */
  private boolean isSyncIndexUpdate(
      @Nonnull OperationContext opContext, @Nonnull MetadataChangeLog metadataChangeLog) {
    // Deletes cannot rely on System Metadata being passed through so can't always be determined by
    // system metadata,
    // for all other types of events should use system metadata rather than the boolean param.
    boolean requiresSyncSearchIndexUpdate =
        SyncSearchIndexUtils.requiresSyncSearchIndexUpdate(
            preProcessHooks, opContext, metadataChangeLog.getSystemMetadata());
    boolean syncIndexUpdateHeader =
        metadataChangeLog.getHeaders() != null
            && metadataChangeLog
                .getHeaders()
                .getOrDefault(SYNC_INDEX_UPDATE_HEADER_NAME, "false")
                .equalsIgnoreCase(Boolean.toString(true));
    return requiresSyncSearchIndexUpdate || syncIndexUpdateHeader;
  }

  boolean preprocessEvent(
      @Nonnull OperationContext opContext, MetadataChangeLog metadataChangeLog) {
    boolean syncGated = isSyncIndexUpdate(opContext, metadataChangeLog);

    if (updateIndicesService != null && syncGated) {
      updateIndicesService.handleChangeEvent(opContext, metadataChangeLog);
      // Drop stale snapshots as soon as secondary storage reflects the write. Batch invalidation
      // at the end of ingestAspects remains as a backstop, but must not be the only path — reads
      // between preprocess and batch completion could otherwise HIT an ACTIVE membership snapshot
      // missing a just-written edge (e.g. corpGroup INCOMING members after addGroupMembers).
      invalidateEntityGraphCacheOnSyncWrite(opContext, metadataChangeLog);
    }
    return syncGated && updateIndicesService != null;
  }

  private void invalidateEntityGraphCacheOnSyncWrite(
      @Nonnull OperationContext opContext, @Nonnull MetadataChangeLog metadataChangeLog) {
    SyncGraphInvalidationBatch batch =
        EntityGraphSyncInvalidationSupport.fromSyncMetadataChangeLog(
            opContext, preProcessHooks, metadataChangeLog);
    if (!batch.isEmpty()) {
      opContext.getEntityGraphCache().invalidateOnSyncBatch(batch);
    }
  }

  @Override
  public Integer getCountAspect(
      @Nonnull OperationContext opContext, @Nonnull String aspectName, @Nullable String urnLike) {
    return aspectDao.countAspect(opContext, aspectName, urnLike);
  }

  @Override
  public Integer countAspect(
      @Nonnull OperationContext opContext,
      @Nonnull RestoreIndicesArgs args,
      @Nonnull Consumer<String> logger) {
    logger.accept(String.format("Args are %s", args));
    return aspectDao.countAspect(opContext, args);
  }

  @Override
  public int countUrnRows(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    // Same store the delete ceiling is read from; a lagging replica would under-count.
    return aspectDao.countUrnRows(primaryRead(opContext), urn.toString());
  }

  @Nonnull
  @Override
  public List<RestoreIndicesResult> restoreIndices(
      @Nonnull OperationContext opContext,
      @Nonnull RestoreIndicesArgs args,
      @Nonnull Consumer<String> logger) {

    logger.accept(String.format("Args are %s", args));
    logger.accept(
        String.format(
            "Reading rows %s through %s (0 == infinite) in batches of %s from the aspects table started.",
            args.start, args.start + args.limit, args.batchSize));

    long startTime = System.currentTimeMillis();

    return aspectDao.streamAspectBatches(
        opContext,
        args,
        stream ->
            stream
                .partition(args.batchSize)
                .map(
                    batch -> {
                      long timeSqlQueryMs = System.currentTimeMillis() - startTime;

                      try {
                        List<EbeanAspectV2> rawBatch = batch.collect(Collectors.toList());
                        List<SystemAspect> systemAspects =
                            EntityUtils.toSystemAspectFromEbeanAspects(
                                opContext, opContext.getRetrieverContext(), rawBatch);

                        RestoreIndicesResult result =
                            restoreIndices(
                                opContext, systemAspects, logger, args.createDefaultAspects());
                        result.timeSqlQueryMs = timeSqlQueryMs;
                        int skippedRows = rawBatch.size() - systemAspects.size();
                        if (skippedRows > 0) {
                          result.ignored += skippedRows;
                        }
                        if (!rawBatch.isEmpty()) {
                          EbeanAspectV2 lastRaw = rawBatch.get(rawBatch.size() - 1);
                          result.lastUrn = lastRaw.getUrn();
                          result.lastAspect = lastRaw.getAspect();
                          result.lastCreatedOn = lastRaw.getCreatedOn();
                        }

                        logger.accept("Batch completed.");
                        try {
                          TimeUnit.MILLISECONDS.sleep(args.batchDelayMs);
                        } catch (InterruptedException e) {
                          throw new RuntimeException(
                              "Thread interrupted while sleeping after successful batch migration.");
                        }

                        return result;
                      } catch (Exception e) {
                        log.error("Error processing aspect for restore indices.", e);
                        RestoreIndicesResult failure = new RestoreIndicesResult();
                        failure.failed = true;
                        return failure;
                      }
                    })
                .collect(Collectors.toList()));
  }

  @Nonnull
  @Override
  public List<RestoreIndicesResult> restoreIndices(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nullable Set<String> inputAspectNames,
      @Nullable Integer inputBatchSize,
      boolean createDefaultAspects)
      throws RemoteInvocationException, URISyntaxException {
    int batchSize = inputBatchSize != null ? inputBatchSize : 100;

    List<RestoreIndicesResult> results = new LinkedList<>();

    for (List<Urn> urnBatch : Iterables.partition(urns, batchSize)) {

      Map<String, Set<Urn>> byEntityType =
          urnBatch.stream().collect(Collectors.groupingBy(Urn::getEntityType, Collectors.toSet()));

      for (Map.Entry<String, Set<Urn>> entityBatch : byEntityType.entrySet()) {
        Set<String> aspectNames =
            inputAspectNames != null
                ? inputAspectNames
                : opContext.getEntityAspectNames(entityBatch.getKey());

        long startTime = System.currentTimeMillis();
        List<SystemAspect> systemAspects =
            EntityUtils.toSystemAspects(
                opContext,
                opContext.getRetrieverContext(),
                getLatestAspect(opContext, entityBatch.getValue(), aspectNames, false).values());
        long timeSqlQueryMs = System.currentTimeMillis() - startTime;

        RestoreIndicesResult result =
            restoreIndices(opContext, systemAspects, s -> {}, createDefaultAspects);
        result.timeSqlQueryMs = timeSqlQueryMs;
        results.add(result);
      }
    }

    return results;
  }

  /**
   * Interface designed to maintain backwards compatibility
   *
   * @param systemAspects
   * @param logger
   * @return
   */
  private RestoreIndicesResult restoreIndices(
      @Nonnull OperationContext opContext,
      List<SystemAspect> systemAspects,
      @Nonnull Consumer<String> logger,
      boolean createDefaultAspects) {
    RestoreIndicesResult result = new RestoreIndicesResult();
    long startTime = System.currentTimeMillis();
    int ignored = 0;
    int rowsMigrated = 0;
    long defaultAspectsCreated = 0;

    LinkedList<Future<?>> futures = new LinkedList<>();

    for (SystemAspect aspect : systemAspects) {
      // 1. Extract an Entity type from the entity Urn
      result.timeGetRowMs = System.currentTimeMillis() - startTime;
      startTime = System.currentTimeMillis();
      Urn urn;
      try {
        urn = aspect.getUrn();
        result.lastUrn = urn.toString();
      } catch (Exception e) {
        logger.accept(
            String.format(
                "Failed to bind Urn with value %s into Urn object: %s. Ignoring row.",
                aspect.getUrn(), e));
        ignored = ignored + 1;
        continue;
      }
      result.timeUrnMs += System.currentTimeMillis() - startTime;
      startTime = System.currentTimeMillis();

      // 2. Verify that the entity associated with the aspect is found in the registry.
      final String entityName = urn.getEntityType();
      final EntitySpec entitySpec;
      try {
        entitySpec = opContext.getEntityRegistry().getEntitySpec(entityName);
      } catch (Exception e) {
        logger.accept(
            String.format(
                "Failed to find entity with name %s in Entity Registry: %s. Ignoring row.",
                entityName, e));
        ignored = ignored + 1;
        continue;
      }
      result.timeEntityRegistryCheckMs += System.currentTimeMillis() - startTime;
      startTime = System.currentTimeMillis();
      final String aspectName = aspect.getAspectName();
      result.lastAspect = aspectName;

      // 3. Verify that the aspect is a valid aspect associated with the entity
      AspectSpec aspectSpec = entitySpec.getAspectSpec(aspectName);
      if (aspectSpec == null) {
        logger.accept(
            String.format(
                "Failed to find aspect with name %s associated with entity named %s",
                aspectName, entityName));
        ignored = ignored + 1;
        continue;
      }
      result.aspectCheckMs += System.currentTimeMillis() - startTime;
      startTime = System.currentTimeMillis();

      // 4. Create record from json aspect
      final RecordTemplate aspectRecord;
      try {
        aspectRecord = aspect.getRecordTemplate();
      } catch (Exception e) {
        logger.accept(
            String.format(
                "Failed to deserialize for entity %s, aspect %s: %s. Ignoring row.",
                entityName, aspectName, e));
        ignored = ignored + 1;
        continue;
      }
      result.createRecordMs += System.currentTimeMillis() - startTime;
      startTime = System.currentTimeMillis();

      // Force indexing to skip diff mode and fix error states
      SystemMetadata latestSystemMetadata = aspect.getSystemMetadata();

      StringMap properties =
          latestSystemMetadata.getProperties() != null
              ? latestSystemMetadata.getProperties()
              : new StringMap();
      properties.put(FORCE_INDEXING_KEY, Boolean.TRUE.toString());
      latestSystemMetadata.setProperties(properties);

      // 5. Produce MAE events for the aspect record
      AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
      futures.add(
          alwaysProduceMCLAsync(
                  opContext,
                  urn,
                  entityName,
                  aspectName,
                  aspectSpec,
                  null,
                  aspectRecord,
                  null,
                  latestSystemMetadata,
                  auditStamp,
                  ChangeType.RESTATE)
              .getFirst());

      // 6. Ensure default aspects are in existence in SQL
      if (createDefaultAspects) {
        List<MCPItem> keyAspect =
            List.of(
                ChangeItemImpl.builder()
                    .urn(urn)
                    .aspectName(entitySpec.getKeyAspectName())
                    .changeType(ChangeType.UPSERT)
                    .entitySpec(entitySpec)
                    .aspectSpec(entitySpec.getKeyAspectSpec())
                    .auditStamp(auditStamp)
                    .systemMetadata(latestSystemMetadata)
                    .recordTemplate(
                        EntityApiUtils.buildKeyAspect(opContext.getEntityRegistry(), urn))
                    .build(opContext.getAspectRetriever()));
        Stream<IngestResult> defaultAspectsResult =
            ingestProposalSync(
                opContext,
                AspectsBatchImpl.builder()
                    .retrieverContext(opContext.getRetrieverContext())
                    .items(keyAspect)
                    .build(opContext));
        defaultAspectsCreated += defaultAspectsResult.count();
      }

      result.sendMessageMs += System.currentTimeMillis() - startTime;

      rowsMigrated++;
    }
    futures.stream()
        .filter(Objects::nonNull)
        .forEach(
            f -> {
              try {
                f.get();
              } catch (InterruptedException | ExecutionException e) {
                throw new RuntimeException(e);
              }
            });

    result.ignored = ignored;
    result.rowsMigrated = rowsMigrated;
    result.defaultAspectsCreated = defaultAspectsCreated;

    producer.flush();

    return result;
  }

  @Override
  public void flushEventProducer() {
    producer.flush();
  }

  /**
   * Lists the entity URNs found in storage.
   *
   * @param entityName the name associated with the entity
   * @param start the start offset
   * @param count the count
   */
  @Override
  public ListUrnsResult listUrns(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      final int start,
      @Nullable Integer count) {
    log.debug(
        "Invoked listUrns with entityName: {}, start: {}, count: {}", entityName, start, count);

    final Optional<EntitySpec> entitySpec =
        handling().entitySpecForData(opContext.getEntityRegistry(), entityName);
    if (entitySpec.isEmpty()) {
      // An entity type this registry doesn't know (e.g. added by a newer version before a
      // rollback) has no urns this version can list.
      UNKNOWN_READ.skipped(opContext.getMetricUtils(), entityName, null, "listUrns");
      return new ListUrnsResult()
          .setStart(start)
          .setCount(0)
          .setTotal(0)
          .setEntities(new UrnArray());
    }

    // If a keyAspect exists, the entity exists.
    final String keyAspectName = entitySpec.get().getKeyAspectSpec().getName();
    final ListResult<String> keyAspectList =
        aspectDao.listUrns(opContext, entityName, keyAspectName, start, count);

    final ListUrnsResult result = new ListUrnsResult();
    result.setStart(start);
    result.setCount(keyAspectList.getValues().size());
    result.setTotal(keyAspectList.getTotalCount());

    // Extract urns
    final UrnArray entityUrns = new UrnArray();
    for (String urn : keyAspectList.getValues()) {
      try {
        entityUrns.add(Urn.createFromString(urn));
      } catch (URISyntaxException e) {
        throw new IllegalArgumentException(
            String.format("Failed to convert urn %s found in db to Urn object.", urn), e);
      }
    }
    result.setEntities(entityUrns);
    return result;
  }

  /**
   * Default implementations. Subclasses should feel free to override if it's more efficient to do
   * so.
   */
  @Override
  public Entity getEntity(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect) {
    return getEntities(opContext, Collections.singleton(urn), aspectNames, alwaysIncludeKeyAspect)
        .values()
        .stream()
        .findFirst()
        .orElse(null);
  }

  /**
   * Deprecated! Use getEntitiesV2 instead.
   *
   * <p>Retrieves multiple entities.
   *
   * @param urns set of urns to fetch
   * @param aspectNames set of aspects to fetch
   * @return a map of {@link Urn} to {@link Entity} object
   */
  @Deprecated
  @Override
  public Map<Urn, Entity> getEntities(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<Urn> urns,
      @Nonnull Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect) {
    log.debug("Invoked getEntities with urns {}, aspects {}", urns, aspectNames);
    if (urns.isEmpty()) {
      return Collections.emptyMap();
    }
    return getSnapshotUnions(opContext, urns, aspectNames, alwaysIncludeKeyAspect)
        .entrySet()
        .stream()
        .collect(
            Collectors.toMap(Map.Entry::getKey, entry -> EntityUtils.toEntity(entry.getValue())));
  }

  @Override
  public Pair<Future<?>, Boolean> alwaysProduceMCLAsync(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final MetadataChangeLog metadataChangeLog) {
    return opContext.withSpan(
        "alwaysProduceMCLAsync",
        () -> {
          if (entitySnapshotting) {
            VersionSnapshotMarkers.stampChangeLog(opContext, urn, metadataChangeLog);
          }
          boolean preprocessed = preprocessEvent(opContext, metadataChangeLog);
          Future<?> future =
              producer.produceMetadataChangeLog(opContext, urn, aspectSpec, metadataChangeLog);
          // TODO Is this trace event ID correct when called in CDC mode?
          Span.current()
              .addEvent(UPDATE_ASPECT_EVENT, mapEventAttributes(metadataChangeLog, opContext));
          return Pair.of(future, preprocessed);
        });
  }

  @VisibleForTesting
  Attributes mapEventAttributes(MetadataChangeLog metadataChangeLog, OperationContext opContext) {
    AttributesBuilder attributesBuilder = Attributes.builder();

    Optional.ofNullable(metadataChangeLog.getSystemMetadata())
        .map(SystemMetadata::getProperties)
        .ifPresent(
            properties -> {
              Optional.ofNullable(properties.get(EVENT_SOURCE_KEY))
                  .ifPresent(eventSource -> attributesBuilder.put(EVENT_SOURCE, eventSource));
              Optional.ofNullable(properties.get(SOURCE_IP_KEY))
                  .ifPresent(sourceIP -> attributesBuilder.put(SOURCE_IP, sourceIP));
              Optional.ofNullable(properties.get(TELEMETRY_TRACE_KEY))
                  .ifPresent(
                      eventSource -> attributesBuilder.put(TELEMETRY_TRACE_ID_ATTR, eventSource));
            });

    mapAspectToUsageEvent(attributesBuilder, metadataChangeLog);

    RequestContext requestContext = opContext.getRequestContext();
    if (requestContext != null) {
      attributesBuilder.put(USER_AGENT_ATTR, requestContext.getUserAgent());
    }

    String actor = metadataChangeLog.getCreated().getActor().toString();
    attributesBuilder.put(USER_ID_ATTR, actor);

    attributesBuilder.put(
        ENTITY_URN_ATTR,
        EntityKeyUtils.getUrnFromEvent(metadataChangeLog, opContext.getEntityRegistry())
            .toString());

    attributesBuilder.put(ENTITY_TYPE_ATTR, metadataChangeLog.getEntityType());

    attributesBuilder.put(ASPECT_NAME_ATTR, metadataChangeLog.getAspectName());

    return attributesBuilder.build();
  }

  /**
   * Right now this is limited to target use cases so the logic is simplified, might make sense to
   * make this entity registry & model driven
   */
  @VisibleForTesting
  void mapAspectToUsageEvent(
      AttributesBuilder attributesBuilder, MetadataChangeLog metadataChangeLog) {
    String aspectName =
        Optional.ofNullable(metadataChangeLog.getAspectName()).orElse(StringUtils.EMPTY);
    ChangeType changeType = metadataChangeLog.getChangeType();
    String eventType;
    if (isCreateOrUpdate(changeType)) {
      switch (aspectName) {
        case ACCESS_TOKEN_KEY_ASPECT_NAME:
          // TODO: Remove case ACCESS_TOKEN_INFO_NAME:
          eventType = DataHubUsageEventType.CREATE_ACCESS_TOKEN_EVENT.getType();
          break;
        case INGESTION_SOURCE_KEY_ASPECT_NAME:
          eventType = DataHubUsageEventType.CREATE_INGESTION_SOURCE_EVENT.getType();
          break;
        case INGESTION_INFO_ASPECT_NAME:
          eventType = DataHubUsageEventType.UPDATE_INGESTION_SOURCE_EVENT.getType();
          break;
        case DATAHUB_POLICY_KEY_ASPECT_NAME:
          eventType = DataHubUsageEventType.CREATE_POLICY_EVENT.getType();
          break;
        case DATAHUB_POLICY_INFO_ASPECT_NAME:
          eventType = DataHubUsageEventType.UPDATE_POLICY_EVENT.getType();
          break;
        case CORP_USER_KEY_ASPECT_NAME:
          eventType = DataHubUsageEventType.CREATE_USER_EVENT.getType();
          break;
        case CORP_USER_CREDENTIALS_ASPECT_NAME:
        case CORP_USER_EDITABLE_INFO_ASPECT_NAME:
        case CORP_USER_INFO_ASPECT_NAME:
        case CORP_USER_SETTINGS_ASPECT_NAME:
        case CORP_USER_STATUS_ASPECT_NAME:
        case GROUP_MEMBERSHIP_ASPECT_NAME:
        case ROLE_MEMBERSHIP_ASPECT_NAME:
        case NATIVE_GROUP_MEMBERSHIP_ASPECT_NAME:
          eventType = DataHubUsageEventType.UPDATE_USER_EVENT.getType();
          break;
        default:
          eventType = DataHubUsageEventType.UPDATE_ASPECT_EVENT.getType();
      }
    } else if (ChangeType.DELETE.equals(changeType)) {
      switch (aspectName) {
        case ACCESS_TOKEN_KEY_ASPECT_NAME:
          eventType = DataHubUsageEventType.REVOKE_ACCESS_TOKEN_EVENT.getType();
          break;
        case DATAHUB_POLICY_KEY_ASPECT_NAME:
          eventType = DataHubUsageEventType.DELETE_POLICY_EVENT.getType();
          break;
        default:
          eventType = DataHubUsageEventType.DELETE_ENTITY_EVENT.getType();
      }
    } else {
      eventType = DataHubUsageEventType.ENTITY_EVENT.getType();
    }
    attributesBuilder.put(EVENT_TYPE_ATTR, eventType);
  }

  private boolean isCreateOrUpdate(ChangeType changeType) {
    return ChangeType.UPSERT.equals(changeType)
        || ChangeType.CREATE.equals(changeType)
        || ChangeType.CREATE_ENTITY.equals(changeType)
        || ChangeType.PATCH.equals(changeType)
        || ChangeType.UPDATE.equals(changeType);
  }

  public List<MCLEmitResult> conditionallyProduceMCLAsync(
      @Nonnull OperationContext opContext, List<MetadataChangeLog> mcls) {
    return mcls.stream()
        .map(
            mcl -> {
              if (!handling()
                  .toleratesUnknown(
                      opContext.getEntityRegistry(), mcl.getEntityType(), mcl.getAspectName())) {
                Urn entityUrn = mcl.getEntityUrn();
                // Strict handling throws for an unknown entity type, as before.
                AspectSpec aspectSpec =
                    handling()
                        .entitySpecForData(opContext.getEntityRegistry(), mcl.getEntityType())
                        .orElseThrow()
                        .getAspectSpec(mcl.getAspectName());
                return conditionallyProduceMCLAsync(opContext, aspectSpec, mcl);
              }
              Optional<AspectSpec> aspectSpec =
                  handling()
                      .aspectSpecForData(
                          opContext.getEntityRegistry(), mcl.getEntityType(), mcl.getAspectName());
              if (aspectSpec.isEmpty()) {
                UNKNOWN_MCL.skipped(
                    opContext.getMetricUtils(),
                    mcl.getEntityType(),
                    mcl.getAspectName(),
                    mcl.getEntityUrn());
                return MCLEmitResult.builder().metadataChangeLog(mcl).build();
              }
              return conditionallyProduceMCLAsync(opContext, aspectSpec.get(), mcl);
            })
        .collect(Collectors.toList());
  }

  public MCLEmitResult conditionallyProduceMCLAsync(
      @Nonnull OperationContext opContext,
      AspectSpec aspectSpec,
      MetadataChangeLog metadataChangeLog) {
    SystemMetadata newSystemMetadata = metadataChangeLog.getSystemMetadata();
    Urn entityUrn = metadataChangeLog.getEntityUrn();

    boolean isNoOp = isNoOp(aspectSpec, metadataChangeLog);
    if (!isNoOp || alwaysEmitChangeLog || shouldAspectEmitChangeLog(aspectSpec)) {
      log.debug("Producing MCL for ingested aspect {}, urn {}", aspectSpec.getName(), entityUrn);

      log.debug("Serialized MCL event: {}", metadataChangeLog);
      Pair<Future<?>, Boolean> emissionStatus =
          alwaysProduceMCLAsync(opContext, entityUrn, aspectSpec, metadataChangeLog);

      // for tracing propagate properties to system meta
      if (newSystemMetadata != null && metadataChangeLog.getSystemMetadata().hasProperties()) {
        if (!newSystemMetadata.hasProperties()) {
          newSystemMetadata.setProperties(
              metadataChangeLog.getSystemMetadata().getProperties(), SetMode.IGNORE_NULL);
        } else {
          newSystemMetadata
              .getProperties()
              .putAll(metadataChangeLog.getSystemMetadata().getProperties());
        }
      }

      return MCLEmitResult.builder()
          .metadataChangeLog(metadataChangeLog)
          .mclFuture(emissionStatus.getFirst())
          .processedMCL(emissionStatus.getSecond())
          .emitted(emissionStatus.getFirst() != null)
          .build();
    } else {
      log.debug(
          "Skipped producing MCL for ingested aspect {}, urn {}. Aspect has not changed.",
          aspectSpec.getName(),
          entityUrn);
      return MCLEmitResult.builder().metadataChangeLog(metadataChangeLog).emitted(false).build();
    }
  }

  private static boolean isNoOp(AspectSpec aspectSpec, MetadataChangeLog mcl) {

    RecordTemplate oldAspect =
        mcl.getPreviousAspectValue() != null
            ? GenericRecordUtils.deserializeAspect(
                mcl.getPreviousAspectValue().getValue(),
                mcl.getPreviousAspectValue().getContentType(),
                aspectSpec)
            : null;
    RecordTemplate newAspect =
        mcl.getAspect() != null
            ? GenericRecordUtils.deserializeAspect(
                mcl.getAspect().getValue(), mcl.getAspect().getContentType(), aspectSpec)
            : null;
    return SystemMetadataUtils.isNoOp(mcl.getSystemMetadata())
        || ValidationApiUtils.normalizedEqual(oldAspect, newAspect);
  }

  public void produceFailedMCPs(
      @Nonnull OperationContext opContext, @Nonnull IngestAspectsResult ingestAspectsResult) {

    if (!ingestAspectsResult.getFailedUpdateAspectResults().isEmpty()) {
      Span currentSpan = Span.current();
      currentSpan.recordException(
          new IllegalStateException("Batch contains failed aspect validations."));
      currentSpan.setStatus(StatusCode.ERROR, "Batch contains failed aspect validations.");
      currentSpan.setAttribute(MetricUtils.ERROR_TYPE, IllegalStateException.class.getName());

      List<Future<?>> futures =
          ingestAspectsResult.getFailedUpdateAspectResults().stream()
              .map(
                  failedItem ->
                      producer.produceFailedMetadataChangeProposalAsync(
                          opContext, failedItem.getFirst(), new HashSet<>(failedItem.getSecond())))
              .collect(Collectors.toList());

      futures.forEach(
          f -> {
            try {
              f.get();
            } catch (InterruptedException | ExecutionException e) {
              throw new RuntimeException(e);
            }
          });
    }
  }

  @Override
  public void ingestEntities(
      @Nonnull OperationContext opContext,
      @Nonnull final List<Entity> entities,
      @Nonnull final AuditStamp auditStamp,
      @Nonnull final List<SystemMetadata> systemMetadata) {
    log.debug("Invoked ingestEntities with entities {}, audit stamp {}", entities, auditStamp);
    Streams.zip(
            entities.stream(),
            systemMetadata.stream(),
            (a, b) -> new Pair<Entity, SystemMetadata>(a, b))
        .forEach(pair -> ingestEntity(opContext, pair.getFirst(), auditStamp, pair.getSecond()));
  }

  @Override
  public SystemMetadata ingestEntity(
      @Nonnull OperationContext opContext, Entity entity, AuditStamp auditStamp) {
    SystemMetadata generatedSystemMetadata = createDefaultSystemMetadata();
    ingestEntity(opContext, entity, auditStamp, generatedSystemMetadata);
    return generatedSystemMetadata;
  }

  @Override
  public void ingestEntity(
      @Nonnull OperationContext opContext,
      @Nonnull Entity entity,
      @Nonnull AuditStamp auditStamp,
      @Nonnull SystemMetadata systemMetadata) {
    log.debug(
        "Invoked ingestEntity with entity {}, audit stamp {} systemMetadata {}",
        entity,
        auditStamp,
        systemMetadata);
    ingestSnapshotUnion(opContext, entity.getValue(), auditStamp, systemMetadata);
  }

  @Nonnull
  protected Map<Urn, Snapshot> getSnapshotUnions(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<Urn> urns,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect) {
    return getSnapshotRecords(opContext, urns, aspectNames, alwaysIncludeKeyAspect)
        .entrySet()
        .stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey, entry -> EntityUtils.toSnapshotUnion(entry.getValue())));
  }

  @Nonnull
  protected Map<Urn, RecordTemplate> getSnapshotRecords(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<Urn> urns,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect) {
    return getLatestAspectUnions(opContext, urns, aspectNames, alwaysIncludeKeyAspect)
        .entrySet()
        .stream()
        // A urn of an entity type this registry doesn't know (e.g. after a rollback) has no
        // snapshot; leave it out, as the V2 reads do, instead of failing the whole batch.
        .filter(entry -> admitRead(opContext, entry.getKey()))
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry -> toSnapshotRecord(opContext, entry.getKey(), entry.getValue())));
  }

  @Nonnull
  protected Map<Urn, List<UnionTemplate>> getLatestAspectUnions(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<Urn> urns,
      @Nonnull final Set<String> aspectNames,
      boolean alwaysIncludeKeyAspect) {
    return this.getLatestAspects(opContext, urns, aspectNames, alwaysIncludeKeyAspect)
        .entrySet()
        .stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry ->
                    entry.getValue().stream()
                        .map(aspectRecord -> toAspectUnion(opContext, entry.getKey(), aspectRecord))
                        .collect(Collectors.toList())));
  }

  private void ingestSnapshotUnion(
      @Nonnull OperationContext opContext,
      @Nonnull final Snapshot snapshotUnion,
      @Nonnull final AuditStamp auditStamp,
      SystemMetadata systemMetadata) {
    final RecordTemplate snapshotRecord =
        RecordUtils.getSelectedRecordTemplateFromUnion(snapshotUnion);
    final Urn urn = com.datahub.util.ModelUtils.getUrnFromSnapshot(snapshotRecord);
    final List<Pair<String, RecordTemplate>> aspectRecordsToIngest =
        NewModelUtils.getAspectsFromSnapshot(snapshotRecord);

    log.debug("Ingesting entity urn {} with system metadata {}", urn, systemMetadata);

    AspectsBatchImpl aspectsBatch =
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                aspectRecordsToIngest.stream()
                    .map(
                        pair ->
                            ChangeItemImpl.builder()
                                .urn(urn)
                                .aspectName(pair.getKey())
                                .recordTemplate(pair.getValue())
                                .auditStamp(auditStamp)
                                .systemMetadata(systemMetadata)
                                .build(opContext.getAspectRetriever()))
                    .collect(Collectors.toList()))
            .build(opContext);

    ingestAspects(opContext, aspectsBatch, true, true);
  }

  protected RecordTemplate toSnapshotRecord(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final List<UnionTemplate> aspectUnionTemplates) {
    final String entityName = urnToEntityName(urn);
    final EntitySpec entitySpec = opContext.getEntityRegistry().getEntitySpec(entityName);
    return com.datahub.util.ModelUtils.newSnapshot(
        getDataTemplateClassFromSchema(entitySpec.getSnapshotSchema(), RecordTemplate.class),
        urn,
        aspectUnionTemplates);
  }

  protected UnionTemplate toAspectUnion(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final RecordTemplate aspectRecord) {
    final EntitySpec entitySpec = opContext.getEntityRegistry().getEntitySpec(urnToEntityName(urn));
    final TyperefDataSchema aspectSchema = entitySpec.getAspectTyperefSchema();
    if (aspectSchema == null) {
      throw new RuntimeException(
          String.format(
              "Aspect schema for %s is null: v4 operation is not supported on this entity registry",
              entitySpec.getName()));
    }
    return com.datahub.util.ModelUtils.newAspectUnion(
        getDataTemplateClassFromSchema(entitySpec.getAspectTyperefSchema(), UnionTemplate.class),
        aspectRecord);
  }

  @Override
  public void setRetentionService(RetentionService<ChangeItemImpl> retentionService) {
    this.retentionService = retentionService;
  }

  /**
   * Not part of the {@link EntityService} interface (avoids a circular dependency between
   * metadata-service/services and metadata-io, where {@link RetentionBuffer} lives). Wired by
   * {@code EntityServiceFactory} via {@code ObjectProvider.getIfAvailable()}; a null (no buffer
   * bean) is normalized to {@link RetentionBuffer#NO_OP} so callers never see null.
   */
  public void setRetentionBuffer(@Nullable RetentionBuffer retentionBuffer) {
    this.retentionBuffer = retentionBuffer != null ? retentionBuffer : RetentionBuffer.NO_OP;
  }

  @Override
  public void setWritable(boolean canWrite) {
    log.debug("Setting writable to {}", canWrite);
    aspectDao.setWritable(canWrite);
  }

  /**
   * Why the shared delete primitive is being invoked. ORDINARY (API/UI/CLI deletion) enforces
   * delete-time guards such as the structured-property soft-delete-first precondition; ROLLBACK
   * (ingestion rollback via {@link #rollbackRun}/{@link #rollbackWithConditions}, including
   * rollback --nuke) bypasses them so a run can always remove what it created.
   */
  enum DeletePurpose {
    ORDINARY,
    ROLLBACK
  }

  @Override
  public RollbackRunResult rollbackRun(
      @Nonnull OperationContext opContext,
      List<AspectRowSummary> aspectRows,
      String runId,
      boolean hardDelete) {
    return rollbackWithConditions(
        opContext, aspectRows, Collections.singletonMap("runId", runId), hardDelete, false);
  }

  @Override
  public RollbackRunResult rollbackWithConditions(
      @Nonnull OperationContext opContext,
      List<AspectRowSummary> aspectRows,
      Map<String, String> conditions,
      boolean hardDelete,
      boolean preProcessHooks) {
    return rollbackWithConditions(
        withRollbackDeletion(opContext),
        aspectRows,
        conditions,
        hardDelete,
        DeletePurpose.ROLLBACK);
  }

  /**
   * Marks the context so validators can tell a rollback from an ordinary delete. It reaches both
   * the delete validation and the nested status write of a soft delete.
   */
  private static OperationContext withRollbackDeletion(@Nonnull OperationContext opContext) {
    final ValidationContext validationContext =
        opContext.getValidationContext() != null
            ? opContext.getValidationContext().toBuilder().isRollbackDeletion(true).build()
            : ValidationContext.builder().isRollbackDeletion(true).build();
    return opContext.toBuilder()
        .validationContext(validationContext)
        .build(opContext.getSessionActorContext(), false);
  }

  /**
   * Direct aspect deletion entrypoint (OpenAPI aspect delete, MCP ChangeType.DELETE, reference
   * cleanup). Overrides the interface default so ordinary deletion is distinguished from ingestion
   * rollback: the default delegates to {@link #rollbackWithConditions}, which bypasses the
   * structured-property delete guard in {@link #deleteAspectWithoutMCL}.
   *
   * <p>{@code preProcessHooks} is inert: the rollback body it previously flowed into never read it,
   * so the private overload does not carry it.
   */
  @Override
  public Optional<RollbackResult> deleteAspect(
      @Nonnull OperationContext opContext,
      String urn,
      String aspectName,
      @Nonnull Map<String, String> conditions,
      boolean hardDelete,
      boolean preProcessHooks) {
    final AspectRowSummary aspectRowSummary =
        new AspectRowSummary().setUrn(urn).setAspectName(aspectName);
    return rollbackWithConditions(
            opContext, List.of(aspectRowSummary), conditions, hardDelete, DeletePurpose.ORDINARY)
        .getRollbackResults()
        .stream()
        .findFirst();
  }

  private RollbackRunResult rollbackWithConditions(
      @Nonnull OperationContext opContext,
      List<AspectRowSummary> aspectRows,
      Map<String, String> conditions,
      boolean hardDelete,
      DeletePurpose deletePurpose) {
    List<AspectRowSummary> removedAspects = new ArrayList<>();
    List<RollbackResult> removedAspectResults = new ArrayList<>();
    AtomicInteger rowsDeletedFromEntityDeletion = new AtomicInteger(0);

    List<Future<?>> futures =
        aspectRows.stream()
            .map(
                aspectToRemove -> {
                  // After a rollback, a run can include rows the newer build wrote for entities or
                  // aspects this build does not know. They cannot be deleted here (no spec to emit
                  // the MCL with), so leave them in place for the newer build instead of failing
                  // the whole rollback on the first one.
                  if (deletePurpose == DeletePurpose.ROLLBACK
                      && !handling()
                          .admitUrn(
                              UNKNOWN_ROLLBACK_ROW,
                              opContext.getEntityRegistry(),
                              opContext.getMetricUtils(),
                              aspectToRemove.getUrn(),
                              aspectToRemove.getAspectName())) {
                    return null;
                  }
                  RollbackResult result =
                      deleteAspectWithoutMCL(
                          opContext,
                          aspectToRemove.getUrn(),
                          aspectToRemove.getAspectName(),
                          conditions,
                          hardDelete,
                          deletePurpose);
                  if (result != null) {
                    // Strict handling keeps the original lookup, which logs and skips an unknown
                    // aspect below instead of throwing.
                    Optional<AspectSpec> aspectSpec =
                        handling()
                                .toleratesUnknown(
                                    opContext.getEntityRegistry(),
                                    result.entityName,
                                    result.aspectName)
                            ? handling()
                                .aspectSpecForData(
                                    opContext.getEntityRegistry(),
                                    result.entityName,
                                    result.aspectName)
                            : opContext
                                .getEntityRegistryContext()
                                .getAspectSpec(result.entityName, result.aspectName);
                    if (!aspectSpec.isPresent()) {
                      log.error(
                          "Issue while rolling back: unknown aspect {} for entity {}",
                          result.entityName,
                          result.aspectName);
                      return null;
                    }

                    rowsDeletedFromEntityDeletion.addAndGet(result.additionalRowsAffected);
                    removedAspects.add(aspectToRemove);
                    removedAspectResults.add(result);
                    if (!cdcModeChangeLog) {
                      return alwaysProduceMCLAsync(
                              opContext,
                              result.getUrn(),
                              result.getEntityName(),
                              result.getAspectName(),
                              aspectSpec.get(),
                              result.getOldValue(),
                              result.getNewValue(),
                              result.getOldSystemMetadata(),
                              result.getNewSystemMetadata(),
                              // The caller's stamp, so the changelog names who removed it.
                              opContext.getAuditStamp(),
                              result.getChangeType())
                          .getFirst();
                    } else {
                      return null; // CDC Consumer will emit the MCL. Nothing to wait on here.
                    }
                  }

                  return null;
                })
            .filter(Objects::nonNull)
            .collect(Collectors.toList());

    futures.forEach(
        f -> {
          try {
            f.get();
          } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
          }
        });

    return new RollbackRunResult(
        removedAspects, rowsDeletedFromEntityDeletion.get(), removedAspectResults);
  }

  /** False, counted and logged, for a urn of an entity type the registry doesn't know. */
  private static boolean admitRead(@Nonnull OperationContext opContext, @Nonnull final Urn urn) {
    return handling()
        .admitEvent(
            UNKNOWN_READ,
            opContext.getEntityRegistry(),
            opContext.getMetricUtils(),
            urn,
            urn.getEntityType(),
            null);
  }

  @Override
  public RollbackRunResult deleteUrn(@Nonnull OperationContext opContext, Urn urn) {
    return deleteUrn(opContext, urn, null);
  }

  @Override
  public RollbackRunResult deleteUrn(
      @Nonnull OperationContext opContext, @Nonnull Urn urn, @Nullable DeleteCeiling ceiling) {
    // No write gate is taken here. It is acquired inside deleteAspectWithoutMCL (the shared
    // DB-delete primitive), which scopes the lock to just the DB transaction and keeps the async
    // MCL
    // emission below (a Kafka round-trip) OUT from under the lock — previously this whole body ran
    // under the gate, holding a Hazelcast lock across the Kafka wait.
    List<AspectRowSummary> removedAspects = new ArrayList<>();
    List<RollbackResult> removedAspectResults = new ArrayList<>();
    Integer rowsDeletedFromEntityDeletion = 0;

    final EntitySpec spec =
        handling()
                .toleratesUnknown(
                    opContext.getEntityRegistry(), PegasusUtils.urnToEntityName(urn), null)
            ? opContext
                .getEntityRegistry()
                .findEntitySpec(PegasusUtils.urnToEntityName(urn))
                .orElseThrow(
                    () ->
                        new IllegalArgumentException(
                            String.format(
                                "Cannot delete %s: its entity type is not in the entity registry",
                                urn)))
            : handling()
                .entitySpecForData(opContext.getEntityRegistry(), PegasusUtils.urnToEntityName(urn))
                .orElseThrow();
    final AspectSpec keySpec = spec.getKeyAspectSpec();
    String keyAspectName = opContext.getKeyAspectName(urn);

    RollbackResult result =
        deleteAspectWithoutMCL(
            opContext,
            urn.toString(),
            keyAspectName,
            Collections.emptyMap(),
            true,
            DeletePurpose.ORDINARY,
            ceiling);

    if (result != null) {
      AspectRowSummary summary = new AspectRowSummary();
      summary.setUrn(urn.toString());
      summary.setKeyAspect(true);
      summary.setAspectName(keyAspectName);
      summary.setVersion(0);
      long aspectTime =
          result.getOldSystemMetadata() != null
                  && result.getOldSystemMetadata().getAspectCreated() != null
              ? result.getOldSystemMetadata().getAspectCreated().getTime()
              : System.currentTimeMillis();
      summary.setTimestamp(aspectTime);

      rowsDeletedFromEntityDeletion = result.additionalRowsAffected;
      removedAspects.add(summary);
      removedAspectResults.add(result);

      Future<?> future = null;
      if (!cdcModeChangeLog) {
        future =
            alwaysProduceMCLAsync(
                    opContext,
                    result.getUrn(),
                    result.getEntityName(),
                    result.getAspectName(),
                    keySpec,
                    result.getOldValue(),
                    result.getNewValue(),
                    result.getOldSystemMetadata(),
                    result.getNewSystemMetadata(),
                    opContext.getAuditStamp(),
                    result.getChangeType())
                .getFirst();
      }

      if (future != null) {
        try {
          future.get();
          Optional.ofNullable(opContext.getSystemTelemetryContext())
              .map(SystemTelemetryContext::getUsageSpanExporter)
              .ifPresent(SpanProcessor::forceFlush);
        } catch (InterruptedException | ExecutionException e) {
          throw new RuntimeException(e);
        }
      }
    } else if (ceiling != null) {
      // Written to since the capture, so the entity stays: delete what was captured, aspect by
      // aspect. Rows newer than the ceiling survive, and nothing is deleted from an entity
      // recreated since the capture.
      ceiling
          .aspectVersions()
          .forEach(
              (aspectName, version) -> {
                if (!aspectName.equals(keyAspectName)) {
                  deleteAspect(
                          opContext,
                          urn.toString(),
                          aspectName,
                          Map.of(
                              DELETE_CONDITION_MAX_VERSION,
                              String.valueOf(version),
                              DELETE_CONDITION_KEY_CREATED_ON,
                              String.valueOf(ceiling.keyCreatedOnMillis())),
                          true)
                      .ifPresent(removedAspectResults::add);
                }
              });
    }

    return new RollbackRunResult(
        removedAspects, rowsDeletedFromEntityDeletion, removedAspectResults);
  }

  @Override
  @Nonnull
  public Optional<DeleteCeiling> captureDeleteCeiling(
      @Nonnull OperationContext opContext, @Nonnull Urn urn) {
    final OperationContext primary = opContext.withReadPreference(ReadPreference.PRIMARY);
    final Map<String, SystemAspect> latest;
    try {
      latest =
          aspectDao
              .getLatestAspects(
                  primary, Map.of(urn.toString(), opContext.getEntityAspectNames(urn)), false)
              .getOrDefault(urn.toString(), Map.of());
    } catch (EntityNotFoundException e) {
      return Optional.empty();
    }
    if (!latest.containsKey(opContext.getKeyAspectName(urn))) {
      return Optional.empty();
    }
    final Map<String, Long> versions = new HashMap<>();
    latest.forEach(
        (aspectName, row) -> {
          // A legacy latest row has no systemMetadata.version (it counts as 1) while its history
          // rows may be numbered higher: bound it by its highest row version instead, or those
          // older rows would survive a bounded aspect delete and be restored as the latest.
          final long version =
              row.getSystemMetadataVersion()
                  .orElseGet(
                      () ->
                          Math.max(
                              1L,
                              Optional.ofNullable(
                                      aspectDao
                                          .getVersionRange(primary, urn.toString(), aspectName)
                                          .getSecond())
                                  .orElse(0L)));
          versions.put(aspectName, version);
        });
    return Optional.of(
        new DeleteCeiling(versions, createdOnMillis(latest.get(opContext.getKeyAspectName(urn)))));
  }

  @Override
  public Set<Urn> exists(
      @Nonnull OperationContext opContext,
      @Nonnull final Collection<Urn> urns,
      @Nullable String aspectName,
      boolean includeSoftDeleted,
      boolean forUpdate) {
    // After a rollback, urns of entity types this build does not know (e.g. graph edges written by
    // a newer build) are reported as non-existent instead of failing the whole lookup.
    final List<Urn> knownUrns =
        urns.stream().filter(urn -> admitRead(opContext, urn)).collect(Collectors.toList());
    if (knownUrns.isEmpty() && handling().toleratesUnknownEntityAspect()) {
      return new HashSet<>();
    }

    final Set<EntityAspectIdentifier> dbKeys =
        knownUrns.stream()
            .map(
                urn ->
                    new EntityAspectIdentifier(
                        urn.toString(),
                        aspectName == null
                            ? opContext
                                .getEntityRegistry()
                                .getEntitySpec(urn.getEntityType())
                                .getKeyAspectSpec()
                                .getName()
                            : aspectName,
                        ASPECT_LATEST_VERSION))
            .collect(Collectors.toSet());
    final Map<EntityAspectIdentifier, EntityAspect> aspects =
        aspectDao.batchGet(opContext, dbKeys, forUpdate);
    final Set<String> existingUrnStrings =
        aspects.values().stream()
            .filter(Objects::nonNull)
            .map(EntityAspect::getUrn)
            .collect(Collectors.toSet());

    Set<Urn> existing =
        knownUrns.stream()
            .filter(urn -> existingUrnStrings.contains(urn.toString()))
            .collect(Collectors.toSet());

    if (includeSoftDeleted) {
      return existing;
    } else {
      // Additionally exclude status.removed == true
      Map<Urn, List<RecordTemplate>> statusResult =
          getLatestAspects(opContext, existing, Set.of(STATUS_ASPECT_NAME), false);
      return existing.stream()
          .filter(
              urn ->
                  // key aspect is always returned, make sure to only consider the status aspect
                  statusResult.getOrDefault(urn, List.of()).stream()
                      .filter(
                          aspect -> STATUS_ASPECT_NAME.equalsIgnoreCase(aspect.schema().getName()))
                      .noneMatch(aspect -> ((Status) aspect).isRemoved()))
          .collect(Collectors.toSet());
    }
  }

  /**
   * Whether the entity's status aspect exists in primary storage with {@code removed=true}. A
   * missing status aspect means the entity is active.
   */
  private boolean isSoftDeleted(@Nonnull OperationContext opContext, @Nonnull final String urn) {
    try {
      final SystemAspect statusAspect =
          aspectDao.getLatestAspect(opContext, urn, STATUS_ASPECT_NAME, false);
      if (statusAspect == null || statusAspect.getRecordTemplate() == null) {
        return false;
      }
      return new Status(statusAspect.getRecordTemplate().data()).isRemoved();
    } catch (EntityNotFoundException e) {
      return false;
    }
  }

  /** Whether the latest version of the given aspect exists in primary storage. */
  private boolean latestAspectExists(
      @Nonnull OperationContext opContext,
      @Nonnull final String urn,
      @Nonnull final String aspectName) {
    try {
      return aspectDao.getLatestAspect(opContext, urn, aspectName, false) != null;
    } catch (EntityNotFoundException e) {
      return false;
    }
  }

  /**
   * Runs the delete validators on a delete of {@code aspectName} of {@code entityUrn}, as {@link
   * #deleteAspectWithoutMCL} does before it opens the delete transaction.
   *
   * @return the item the validators accepted
   */
  private MCPItem validateDeleteItem(
      @Nonnull OperationContext opContext, @Nonnull Urn entityUrn, @Nonnull String aspectName) {
    // The caller's stamp, as on the delete changelog: the soft-delete status and the side-effect
    // changelogs name who removed it, and the system only when the system runs it.
    final MCPItem deleteItem =
        DeleteItemImpl.builder()
            .urn(entityUrn)
            .aspectName(aspectName)
            .auditStamp(opContext.getAuditStamp())
            .build(opContext.getAspectRetriever());

    final ValidationExceptionCollection exceptions =
        AspectsBatch.validateProposed(
            opContext, List.of(deleteItem), opContext.getRetrieverContext(), opContext);
    if (!exceptions.isEmpty()) {
      throw new ValidationException(
          collectMetrics(opContext.getMetricUtils().orElse(null), exceptions));
    }
    return deleteItem;
  }

  /**
   * Ordinary destructive deletion of a structured property (hard-deleting the entity, or directly
   * deleting its propertyDefinition aspect) is only permitted once the property is soft-deleted.
   * Rollback-purpose deletion (ingestion rollback / nuke) and true system sessions are exempt.
   */
  private static boolean guardsStructuredPropertyDelete(
      @Nonnull OperationContext opContext,
      @Nonnull Urn entityUrn,
      @Nonnull String aspectName,
      boolean entityWideHardDelete,
      @Nonnull DeletePurpose deletePurpose) {
    return STRUCTURED_PROPERTY_ENTITY_NAME.equals(entityUrn.getEntityType())
        && (entityWideHardDelete || STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME.equals(aspectName))
        && deletePurpose == DeletePurpose.ORDINARY
        && !opContext.isSystemAuth()
        // Oversized-aspect remediation must be able to remove a poisoned propertyDefinition
        // regardless of soft-delete state (same exemption as AspectSizePayloadValidator);
        // its rejection would otherwise be swallowed by processPendingDeletions and the
        // aspect would stay oversized forever.
        && !(opContext.getValidationContext() != null
            && opContext.getValidationContext().isRemediationDeletion());
  }

  /**
   * Deleting a nonexistent target aspect is a no-op today and must stay one (idempotent cleanup),
   * so this only rejects when the aspect being deleted actually exists. {@code
   * primaryReadOpContext} must read from PRIMARY: the documented two-step (soft-delete, then hard
   * delete) is read-your-writes, and a lagging read replica could miss the just-committed status
   * row and wrongly reject the hard delete.
   */
  private void rejectUnlessSoftDeleted(
      @Nonnull OperationContext primaryReadOpContext,
      @Nonnull Urn entityUrn,
      @Nonnull String aspectName) {
    final String urn = entityUrn.toString();
    if (!isSoftDeleted(primaryReadOpContext, urn)
        && latestAspectExists(primaryReadOpContext, urn, aspectName)) {
      throw new IllegalArgumentException(
          String.format(
              "Hard delete rejected for structured property qualifiedName '%s'. Hard deletion "
                  + "can leave a permanent entity-index mapping for this normalized name, "
                  + "preventing reuse until the affected entity indices are reindexed with "
                  + "SystemUpdate. Soft-delete the property first to confirm, or leave it "
                  + "soft-deleted; soft deletion is reversible.",
              entityUrn.getId()));
    }
  }

  @Override
  public void validateKeyDelete(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    final String keyAspectName = opContext.getKeyAspectName(urn);
    validateDeleteItem(opContext, urn, keyAspectName);
    if (guardsStructuredPropertyDelete(
        opContext, urn, keyAspectName, true, DeletePurpose.ORDINARY)) {
      rejectUnlessSoftDeleted(
          opContext.withReadPreference(ReadPreference.PRIMARY), urn, keyAspectName);
    }
  }

  /** Does not emit MCL */
  @VisibleForTesting
  @Nullable
  RollbackResult deleteAspectWithoutMCL(
      @Nonnull OperationContext opContext,
      String urn,
      String aspectName,
      @Nonnull Map<String, String> conditions,
      boolean hardDelete) {
    return deleteAspectWithoutMCL(
        opContext, urn, aspectName, conditions, hardDelete, DeletePurpose.ORDINARY);
  }

  /** Does not emit MCL */
  @Nullable
  RollbackResult deleteAspectWithoutMCL(
      @Nonnull OperationContext opContext,
      String urn,
      String aspectName,
      @Nonnull Map<String, String> conditions,
      boolean hardDelete,
      DeletePurpose deletePurpose) {
    return deleteAspectWithoutMCL(
        opContext, urn, aspectName, conditions, hardDelete, deletePurpose, null);
  }

  /**
   * System metadata for the surviving row once a rollback restores it over the discarded latest
   * row. The version moves one past the discarded row's, so the restore is a later change than the
   * edit it undid, and the next write keeps climbing. The creation time is the later of the two
   * rows': a legacy row without aspectCreated takes its own createdOn, which can be earlier than
   * the discarded row's, and (createdTime, version) must still order after the discarded token.
   */
  @Nullable
  static SystemMetadata restoredRowSystemMetadata(
      @Nullable SystemMetadata surviving, @Nullable SystemMetadata discarded) {
    if (surviving == null) {
      return null;
    }
    if (discarded == null) {
      return surviving;
    }
    String discardedVersion = discarded.getVersion(GetMode.NULL);
    if (discardedVersion != null) {
      surviving.setVersion(String.valueOf(Long.parseLong(discardedVersion) + 1));
    }
    AuditStamp discardedCreated = discarded.getAspectCreated(GetMode.NULL);
    AuditStamp survivingCreated = surviving.getAspectCreated(GetMode.NULL);
    if (discardedCreated != null
        && (survivingCreated == null || discardedCreated.getTime() > survivingCreated.getTime())) {
      surviving.setAspectCreated(discardedCreated);
    }
    return surviving;
  }

  /**
   * @param ceiling with a key-aspect hard delete: the entity goes only when every latest row of it,
   *     read under lock in the delete transaction, is at or below its captured version and none is
   *     new since the capture; otherwise nothing is deleted
   */
  @Nullable
  private RollbackResult deleteAspectWithoutMCL(
      @Nonnull OperationContext opContext,
      String urn,
      String aspectName,
      @Nonnull Map<String, String> conditions,
      boolean hardDelete,
      DeletePurpose deletePurpose,
      @Nullable DeleteCeiling ceiling) {
    // The caller's stamp, as on the delete changelog: the soft-delete status and the side-effect
    // changelogs name who removed it, and the system only when the system runs it.
    final AuditStamp auditStamp = opContext.getAuditStamp();

    // Validate pre-conditions before running queries
    Urn entityUrn = UrnUtils.getUrn(urn);
    MCPItem deleteItem = validateDeleteItem(opContext, entityUrn, aspectName);

    // Hard delete wipes all aspects in one shot; capture aspects needed by post-commit side
    // effects before deleteUrn. Structured properties: PropertyDefinitionDeleteSideEffect.
    // Data products: DataProductAssetsSideEffect scrubs asset-side dataProducts membership.
    final PropertyDefinitionBeforeHardDelete propertyDefinitionBeforeHardDelete =
        new PropertyDefinitionBeforeHardDelete();
    final DataProductPropertiesBeforeHardDelete dataProductPropertiesBeforeHardDelete =
        new DataProductPropertiesBeforeHardDelete();

    final boolean entityWideHardDelete =
        hardDelete && aspectName.equals(opContext.getKeyAspectName(entityUrn));
    final boolean guardStructuredPropertyDelete =
        guardsStructuredPropertyDelete(
            opContext, entityUrn, aspectName, entityWideHardDelete, deletePurpose);

    // Gate the shared DB-delete primitive at the (urn, aspect) conflict unit, off the DB
    // connection,
    // BEFORE opening the delete transaction; release after commit/rollback. (scoped mode only;
    // no-op
    // otherwise.) A normal delete touches one aspect, so it locks just (urn, aspectName). A
    // hard-delete of the KEY aspect wipes the whole entity (deleteUrn), so it must serialize
    // against
    // ANY aspect write on this URN — it locks the entity's full aspect key-set (wide).
    // Delete↔upsert
    // safety is key-set overlap, not a permanent URN-wide lock on every ingest. The async MCL
    // emission callers run after this returns stays OUT from under the lock.
    final Collection<String> gateKeys;
    if (entityWideHardDelete) {
      gateKeys =
          opContext.getEntityAspectNames(entityUrn).stream()
              .map(a -> writeGateKey(urn, a))
              .collect(Collectors.toList());
    } else if (guardStructuredPropertyDelete) {
      // A guarded propertyDefinition delete also locks the status key so the soft-delete
      // precondition below cannot race a concurrent status write on this URN.
      gateKeys = List.of(writeGateKey(urn, aspectName), writeGateKey(urn, STATUS_ASPECT_NAME));
    } else {
      gateKeys = List.of(writeGateKey(urn, aspectName));
    }
    final RollbackResult result;
    try (EntityWriteLock.LockHandle writeGate = acquireWriteGate(opContext, gateKeys)) {
      // Deleting a nonexistent target aspect is a no-op today and must stay one (idempotent
      // cleanup), so the guard only fires when the aspect being deleted actually exists. Both
      // precondition reads are pinned to PRIMARY: the documented two-step (soft-delete, then
      // hard delete) is read-your-writes, and a lagging read replica could miss the
      // just-committed status row and wrongly reject the hard delete. (The reverse staleness —
      // missing the target aspect and skipping the guard — would be benign: the delete
      // transaction's own primary read would find nothing and no-op.)
      final OperationContext primaryReadOpContext =
          guardStructuredPropertyDelete
              ? opContext.withReadPreference(ReadPreference.PRIMARY)
              : opContext;
      if (guardStructuredPropertyDelete) {
        rejectUnlessSoftDeleted(primaryReadOpContext, entityUrn, aspectName);
      }
      result =
          aspectDao
              .runInTransactionWithRetry(
                  opContext,
                  (txContext) -> {
                    Integer additionalRowsDeleted = 0;

                    // 1. Fetch the latest existing version of the aspect.
                    SystemAspect latest = null;
                    try {
                      final String keyCreatedOn = conditions.get(DELETE_CONDITION_KEY_CREATED_ON);
                      if (conditions.containsKey(DELETE_CONDITION_MAX_VERSION)
                          || keyCreatedOn != null) {
                        // Bounded by version or by entity: lock the rows (the key row with the
                        // aspect, in one ordered read) so a write cannot land between the check
                        // and the delete.
                        final String keyAspectName = opContext.getKeyAspectName(entityUrn);
                        final Set<String> lockedAspectNames = new HashSet<>();
                        lockedAspectNames.add(aspectName);
                        if (keyCreatedOn != null) {
                          lockedAspectNames.add(keyAspectName);
                        }
                        final Map<String, SystemAspect> locked =
                            aspectDao
                                .getLatestAspectsLocked(opContext, Map.of(urn, lockedAspectNames))
                                .getOrDefault(urn, Map.of());
                        // 1.0 A different key row: the entity was deleted, or recreated, since.
                        if (keyCreatedOn != null
                            && (locked.get(keyAspectName) == null
                                || createdOnMillis(locked.get(keyAspectName))
                                    != Long.parseLong(keyCreatedOn))) {
                          return TransactionResult.rollback();
                        }
                        latest = locked.get(aspectName);
                      } else {
                        latest = aspectDao.getLatestAspect(opContext, urn, aspectName, false);
                      }
                    } catch (EntityNotFoundException e) {
                      log.debug("Delete non-existing aspect. urn {} aspect {}", urn, aspectName);
                      opContext
                          .getMetricUtils()
                          .ifPresent(
                              metricUtils ->
                                  metricUtils.increment(
                                      EntityServiceImpl.class, "delete_nonexisting", 1));
                    }

                    // 1.1 If no latest exists, skip this aspect
                    if (latest == null) {
                      return TransactionResult.rollback();
                    }

                    // 2. Compare the match conditions, if they don't match, ignore.
                    SystemMetadata latestSystemMetadata = latest.getSystemMetadata();
                    if (!filterMatch(
                        latestSystemMetadata,
                        ConditionalWriteValidator.resolveAspectVersion(latest),
                        conditions)) {
                      return TransactionResult.rollback();
                    }

                    // 3. Check if this is a key aspect
                    Boolean isKeyAspect = opContext.getKeyAspectName(entityUrn).equals(aspectName);

                    // 3.1 A bounded entity delete: anything written since the capture keeps it.
                    if (isKeyAspect
                        && hardDelete
                        && ceiling != null
                        && !withinCeiling(opContext, entityUrn, ceiling)) {
                      return TransactionResult.rollback();
                    }

                    // 3.2 Rolling back a run deletes an entity only while the run still owns all
                    // of it. If anything else was written to it since, keep it and what was
                    // written; the run's other rows are rolled back one by one, each only while
                    // it is still the run's. Checked before any row is touched.
                    if (isKeyAspect
                        && hardDelete
                        && deletePurpose == DeletePurpose.ROLLBACK
                        && conditions.containsKey("runId")
                        && !ownedOnlyByRun(opContext, entityUrn, conditions.get("runId"))) {
                      log.debug(
                          "Rollback of run {} keeps {}: it has aspects written by others",
                          conditions.get("runId"),
                          urn);
                      return TransactionResult.rollback();
                    }

                    // 4. Fetch all preceding aspects, that match
                    List<SystemAspect> aspectsToDelete = new ArrayList<>();
                    Pair<Long, Long> versionRange =
                        aspectDao.getVersionRange(opContext, urn, aspectName);
                    if (versionRange.getFirst() == null
                        || versionRange.getSecond() == null
                        || versionRange.getFirst() < 0
                        || versionRange.getSecond() < 0) {
                      log.debug(
                          "Delete skipped due to empty version range. urn {} aspect {}",
                          urn,
                          aspectName);
                      return TransactionResult.rollback();
                    }
                    long minVersion = versionRange.getFirst();
                    long maxVersion = versionRange.getSecond();

                    EntityAspect.EntitySystemAspect survivingAspect = null;

                    boolean filterMatch = true;
                    while (maxVersion > minVersion && filterMatch) {
                      EntityAspect.EntitySystemAspect candidateAspect =
                          (EntityAspect.EntitySystemAspect)
                              EntityUtils.toSystemAspect(
                                      opContext,
                                      opContext.getRetrieverContext(),
                                      aspectDao.getAspect(opContext, urn, aspectName, maxVersion))
                                  .orElse(null);
                      SystemMetadata previousSysMetadata =
                          candidateAspect != null ? candidateAspect.getSystemMetadata() : null;
                      filterMatch =
                          previousSysMetadata != null
                              && filterMatch(previousSysMetadata, maxVersion, conditions);
                      if (filterMatch) {
                        aspectsToDelete.add(candidateAspect);
                      } else if (candidateAspect == null) {
                        // potential gap
                        filterMatch = true;
                      } else {
                        survivingAspect = candidateAspect;
                      }
                      maxVersion = maxVersion - 1;
                    }

                    // Delete validation hooks
                    ValidationExceptionCollection preCommitExceptions =
                        AspectsBatch.validatePreCommit(
                            primaryRead(opContext),
                            aspectsToDelete.stream()
                                .map(
                                    toDelete ->
                                        DeleteItemImpl.builder()
                                            .urn(toDelete.getUrn())
                                            .aspectName(toDelete.getAspectName())
                                            .auditStamp(auditStamp)
                                            .build(opContext.getAspectRetriever()))
                                .collect(Collectors.toList()),
                            opContext.getRetrieverContext(),
                            opContext);
                    if (!preCommitExceptions.isEmpty()) {
                      throw new ValidationException(
                          collectMetrics(
                              opContext.getMetricUtils().orElse(null), preCommitExceptions));
                    }

                    // 5. Apply deletes and fix up latest row
                    aspectsToDelete.forEach(
                        aspect ->
                            aspectDao.deleteAspect(
                                opContext,
                                aspect.getUrn(),
                                aspect.getAspectName(),
                                aspect.getVersion()));

                    // Read before the surviving row is copied over the latest row below.
                    final RecordTemplate discardedValue = latest.getRecordTemplate();
                    SystemMetadata restoredSystemMetadata = null;
                    if (survivingAspect != null) {
                      // if there was a surviving aspect, copy its information into the latest row
                      // eBean does not like us updating a pkey column (version) for the surviving
                      // aspect
                      // as a result we copy information from survivingAspect to latest and delete
                      // survivingAspect
                      restoreStoredReferences(opContext, survivingAspect);
                      restoredSystemMetadata =
                          restoredRowSystemMetadata(
                              survivingAspect.getSystemMetadata(), latestSystemMetadata);
                      latest.setRecordTemplate(survivingAspect.getRecordTemplate());
                      latest.setSystemMetadata(restoredSystemMetadata);
                      latest.setAuditStamp(survivingAspect.getAuditStamp());

                      Optional<EntityAspect> survivingResult =
                          aspectDao.updateAspect(opContext, txContext, latest);

                      // metrics
                      aspectDao.incrementWriteMetrics(
                          opContext,
                          aspectName,
                          1,
                          survivingResult.map(r -> r.getMetadata().getBytes().length).orElse(0));

                      if (survivingAspect.getVersion() > 0) {
                        aspectDao.deleteAspect(
                            opContext,
                            survivingAspect.getUrn(),
                            survivingAspect.getAspectName(),
                            survivingAspect.getVersion());
                      }
                    } else {
                      if (isKeyAspect) {
                        if (hardDelete) {
                          // If this is the key aspect, delete the entity entirely.
                          // If Using CDCs, need to ensure key aspect is the deleted last.
                          if (STRUCTURED_PROPERTY_ENTITY_NAME.equals(entityUrn.getEntityType())) {
                            try {
                              // getLatestAspect returns null (rather than throwing) when the
                              // entity row exists but this aspect does not — e.g. a status-only
                              // structured property created via the aspect API. Nothing to
                              // capture; the hard delete proceeds and the definition-delete side
                              // effect simply has nothing to clean up.
                              SystemAspect definitionAspect =
                                  aspectDao.getLatestAspect(
                                      opContext,
                                      urn,
                                      STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                                      false);
                              if (definitionAspect != null) {
                                propertyDefinitionBeforeHardDelete.definition =
                                    definitionAspect.getRecordTemplate();
                                propertyDefinitionBeforeHardDelete.metadata =
                                    definitionAspect.getSystemMetadata();
                              } else {
                                log.debug(
                                    "No {} aspect to capture before hard delete of {}",
                                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                                    urn);
                              }
                            } catch (EntityNotFoundException e) {
                              log.debug(
                                  "No {} aspect to capture before hard delete of {}",
                                  STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                                  urn);
                            }
                          }
                          if (DATA_PRODUCT_ENTITY_NAME.equals(entityUrn.getEntityType())) {
                            SystemAspect propertiesAspect =
                                aspectDao.getLatestAspect(
                                    opContext, urn, DATA_PRODUCT_PROPERTIES_ASPECT_NAME, false);
                            if (propertiesAspect != null) {
                              dataProductPropertiesBeforeHardDelete.properties =
                                  propertiesAspect.getRecordTemplate();
                              dataProductPropertiesBeforeHardDelete.metadata =
                                  propertiesAspect.getSystemMetadata();
                            } else {
                              log.debug(
                                  "No {} aspect to capture before hard delete of {}",
                                  DATA_PRODUCT_PROPERTIES_ASPECT_NAME,
                                  urn);
                            }
                          }
                          if (ceiling == null) {
                            additionalRowsDeleted = aspectDao.deleteUrn(opContext, txContext, urn);
                          } else {
                            // Only what was captured, locked by withinCeiling: an aspect created
                            // since (its first row was not there to lock) is left in place, and
                            // then so is the entity.
                            final Set<String> notCaptured =
                                opContext.getEntityAspectNames(entityUrn).stream()
                                    .filter(a -> !ceiling.aspectVersions().containsKey(a))
                                    .collect(Collectors.toSet());
                            additionalRowsDeleted =
                                aspectDao.deleteUrnExcept(opContext, txContext, urn, notCaptured);
                            if (!notCaptured.isEmpty()
                                && !aspectDao
                                    .getLatestAspectsLocked(opContext, Map.of(urn, notCaptured))
                                    .getOrDefault(urn, Map.of())
                                    .isEmpty()) {
                              return TransactionResult.rollback();
                            }
                          }
                        } else if (deleteItem
                            .getEntitySpec()
                            .hasAspect(Constants.STATUS_ASPECT_NAME)) {
                          // Soft delete: set removed=true.
                          final Status statusAspect = new Status();
                          statusAspect.setRemoved(true);

                          final MetadataChangeProposal gmce = new MetadataChangeProposal();
                          gmce.setEntityUrn(entityUrn);
                          gmce.setChangeType(ChangeType.UPSERT);
                          gmce.setEntityType(entityUrn.getEntityType());
                          gmce.setAspectName(Constants.STATUS_ASPECT_NAME);
                          gmce.setAspect(GenericRecordUtils.serializeAspect(statusAspect));

                          // Re-entrant gate acquire: this nested ingest re-acquires the write gate
                          // for the SAME urn on the SAME thread that already holds it (taken in
                          // deleteAspectWithoutMCL). The Hazelcast IMap lock is re-entrant per
                          // (thread, key), so this does not self-deadlock; the no-op backend is
                          // trivially re-entrant too.
                          //
                          // KNOWN LIMITATION (lock-placement pass): this synchronous nested ingest
                          // runs its MCL emission + post-commit retention while the outer write
                          // gate
                          // is still held, so concurrent writers on this URN wait for the full
                          // soft-delete ingest, not just its DB transaction. Liveness-only, not
                          // correctness (reentrant; CAS still guards; the lease bounds any hang),
                          // on
                          // an infrequent path (key-aspect soft-delete under same-URN contention).
                          // Scoping the gate to just the DB write here needs the same
                          // lock-placement
                          // refactor as the outer-retry-backoff case and is deferred with it.
                          this.ingestProposal(opContext, gmce, auditStamp, false);
                        }
                      } else {
                        // Else, only delete the specific aspect.
                        aspectDao.deleteAspect(
                            opContext,
                            latest.getUrn(),
                            latest.getAspectName(),
                            latest.getVersion());
                      }
                    }

                    // 6. Emit the Update
                    try {
                      // Old is the discarded latest row; new is the row the rollback restored, if
                      // any.
                      final RecordTemplate newValue =
                          survivingAspect == null ? null : survivingAspect.getRecordTemplate();

                      final Urn urnObj = Urn.createFromString(urn);
                      // We are not deleting key aspect if hardDelete has not been set so do not
                      // return a
                      // rollback result
                      if (isKeyAspect && !hardDelete) {
                        return TransactionResult.rollback();
                      }
                      return TransactionResult.commit(
                          new RollbackResult(
                              urnObj,
                              urnObj.getEntityType(),
                              latest.getAspectName(),
                              discardedValue,
                              newValue,
                              latestSystemMetadata,
                              newValue == null ? null : restoredSystemMetadata,
                              survivingAspect == null ? ChangeType.DELETE : ChangeType.UPSERT,
                              isKeyAspect,
                              additionalRowsDeleted));
                    } catch (URISyntaxException e) {
                      throw new RuntimeException(
                          String.format("Failed to emit the update for urn %s", urn));
                    } catch (IllegalStateException e) {
                      log.warn(
                          "Unable to find aspect, rollback result will not be sent. Error: {}",
                          e.getMessage());
                      return TransactionResult.rollback();
                    }
                  },
                  DEFAULT_MAX_TRANSACTION_RETRY)
              .stream()
              .findFirst()
              .orElse(null);
    }

    if (result != null) {
      List<MetadataChangeLog> mclsForSideEffects = new ArrayList<>();
      if (propertyDefinitionBeforeHardDelete.definition != null) {
        mclsForSideEffects.add(
            constructMCL(
                null,
                urnToEntityName(entityUrn),
                entityUrn,
                ChangeType.DELETE,
                STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                auditStamp,
                null,
                null,
                propertyDefinitionBeforeHardDelete.definition,
                propertyDefinitionBeforeHardDelete.metadata));
      }
      if (dataProductPropertiesBeforeHardDelete.properties != null) {
        mclsForSideEffects.add(
            constructMCL(
                null,
                urnToEntityName(entityUrn),
                entityUrn,
                ChangeType.DELETE,
                DATA_PRODUCT_PROPERTIES_ASPECT_NAME,
                auditStamp,
                null,
                null,
                dataProductPropertiesBeforeHardDelete.properties,
                dataProductPropertiesBeforeHardDelete.metadata));
      }
      mclsForSideEffects.add(result.toMCL(auditStamp));
      // Only a hard run rollback that deletes the row filters its side effects. One that restores
      // an earlier version runs them as any other write does: the restored value can still
      // reference what the cleanup removes. A soft rollback lists only rows of entities that are
      // not soft-deleted, so it may never reach a target the filter would count on it removing.
      // The filter checks the run id alone, so a rollback with other conditions is not filtered.
      final boolean filterSideEffects =
          deletePurpose == DeletePurpose.ROLLBACK
              && hardDelete
              && result.getChangeType() == ChangeType.DELETE
              && conditions.size() == 1
              && conditions.get("runId") != null;
      processPostCommitMCLSideEffects(
          opContext, mclsForSideEffects, filterSideEffects ? conditions.get("runId") : null);
      if (result.getChangeType() == ChangeType.DELETE) {
        // Key-aspect / hard delete → entity-wide invalidation (aspectName null in batch).
        // Intentionally not gated on UI source / sync-index header (unlike ingest/MCL paths):
        // destructive deletes should invalidate cache immediately rather than wait for TTL.
        SyncGraphInvalidationBatch invalidationBatch =
            EntityGraphSyncInvalidationSupport.fromSyncEntityDelete(
                opContext,
                entityUrn.toString(),
                entityUrn.getEntityType(),
                result.getAspectName(),
                Boolean.TRUE.equals(result.getKeyAffected()));
        if (!invalidationBatch.isEmpty()) {
          opContext.getEntityGraphCache().invalidateImmediately(invalidationBatch);
        }
      } else if (result.getChangeType() == ChangeType.UPSERT) {
        SyncGraphInvalidationBatch invalidationBatch =
            EntityGraphSyncInvalidationSupport.fromSyncAspectRollback(
                opContext, entityUrn.toString(), entityUrn.getEntityType(), result.getAspectName());
        if (!invalidationBatch.isEmpty()) {
          opContext.getEntityGraphCache().invalidateImmediately(invalidationBatch);
        }
      }
    }

    return result;
  }

  /**
   * @param version the row's version: the latest row's {@code systemMetadata.version}, a history
   *     row's row version
   */
  protected boolean filterMatch(
      @Nonnull SystemMetadata systemMetadata, long version, Map<String, String> conditions) {
    String runIdCondition = conditions.getOrDefault("runId", null);
    if (runIdCondition != null) {
      if (!runIdCondition.equals(systemMetadata.getRunId())) {
        return false;
      }
    }
    String registryNameCondition = conditions.getOrDefault("registryName", null);
    if (registryNameCondition != null) {
      if (!registryNameCondition.equals(systemMetadata.getRegistryName())) {
        return false;
      }
    }
    String registryVersionCondition = conditions.getOrDefault("registryVersion", null);
    if (registryVersionCondition != null) {
      if (!registryVersionCondition.equals(systemMetadata.getRegistryVersion())) {
        return false;
      }
    }
    String maxVersionCondition = conditions.getOrDefault(DELETE_CONDITION_MAX_VERSION, null);
    if (maxVersionCondition != null) {
      if (version > Long.parseLong(maxVersionCondition)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Whether every latest row of {@code urn}, read with {@code forUpdate}, is at or below its
   * captured version: none was written, or created, since the capture.
   */
  private boolean withinCeiling(
      @Nonnull OperationContext opContext, @Nonnull Urn urn, @Nonnull DeleteCeiling ceiling) {
    final Map<String, SystemAspect> latest =
        aspectDao
            .getLatestAspectsLocked(
                opContext, Map.of(urn.toString(), opContext.getEntityAspectNames(urn)))
            .getOrDefault(urn.toString(), Map.of());
    // Versions restart at 1 when an entity is deleted and recreated; its key row then differs.
    final SystemAspect key = latest.get(opContext.getKeyAspectName(urn));
    if (key == null || createdOnMillis(key) != ceiling.keyCreatedOnMillis()) {
      return false;
    }
    return latest.entrySet().stream()
        .allMatch(
            row -> {
              final Long bound = ceiling.aspectVersions().get(row.getKey());
              return bound != null
                  && ConditionalWriteValidator.resolveAspectVersion(row.getValue()) <= bound;
            });
  }

  /**
   * Whether every latest aspect of the entity, other than its status, was last written by {@code
   * runId}. A write by anyone else, another run or a write with no run id such as a UI edit, means
   * rolling back the run must not delete the entity. Locks the rows of the aspects the registry
   * knows, like {@link #withinCeiling}; while unknown data is tolerated it also reads, without
   * locking, the rows a newer version stored for aspects the registry doesn't know.
   */
  private boolean ownedOnlyByRun(
      @Nonnull OperationContext opContext, @Nonnull Urn urn, @Nonnull String runId) {
    final Map<String, SystemAspect> latest =
        aspectDao
            .getLatestAspectsLocked(
                opContext, Map.of(urn.toString(), opContext.getEntityAspectNames(urn)))
            .getOrDefault(urn.toString(), Map.of());
    // The key being rolled back must be among the rows read; reading nothing proves nothing, so
    // keep the entity (as withinCeiling does) rather than delete it on an empty match.
    if (!latest.containsKey(opContext.getKeyAspectName(urn))) {
      return false;
    }
    final boolean registryRowsOwned =
        latest.entrySet().stream()
            .filter(row -> !STATUS_ASPECT_NAME.equals(row.getKey()))
            .allMatch(
                row ->
                    row.getValue().getSystemMetadata() != null
                        && runId.equals(row.getValue().getSystemMetadata().getRunId(GetMode.NULL)));
    if (!registryRowsOwned
        || !handling().toleratesUnknown(opContext.getEntityRegistry(), urn.getEntityType(), null)) {
      return registryRowsOwned;
    }
    // A newer version (read after a rollback) can store aspects this registry doesn't know; the
    // read above can't see them. Deleting the entity would delete such a row written by another
    // run too, so it counts like any other aspect.
    return aspectDao.getLatestRowsOfUrn(opContext, urn.toString()).stream()
        .filter(row -> !latest.containsKey(row.getAspect()))
        .filter(row -> !STATUS_ASPECT_NAME.equals(row.getAspect()))
        .allMatch(
            row ->
                runId.equals(
                    SystemMetadataUtils.parseSystemMetadata(row.getSystemMetadata())
                        .getRunId(GetMode.NULL)));
  }

  private static long createdOnMillis(@Nonnull SystemAspect row) {
    return row.getCreatedOn() == null ? 0L : row.getCreatedOn().getTime();
  }

  protected AuditStamp createSystemAuditStamp() {
    return new AuditStamp()
        .setActor(UrnUtils.getUrn(SYSTEM_ACTOR))
        .setTime(System.currentTimeMillis());
  }

  @Nonnull
  private Map<EntityAspectIdentifier, EntityAspect> getLatestAspect(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<Urn> urns,
      @Nonnull final Set<String> aspectNames,
      boolean forUpdate) {

    log.debug("Invoked getLatestAspects with urns: {}, aspectNames: {}", urns, aspectNames);

    // Create DB keys
    final Set<EntityAspectIdentifier> dbKeys =
        urns.stream()
            .map(
                urn -> {
                  final Set<String> aspectsToFetch =
                      aspectNames.isEmpty() ? opContext.getEntityAspectNames(urn) : aspectNames;
                  return aspectsToFetch.stream()
                      .map(
                          aspectName ->
                              new EntityAspectIdentifier(
                                  urn.toString(), aspectName, ASPECT_LATEST_VERSION))
                      .collect(Collectors.toList());
                })
            .flatMap(List::stream)
            .collect(Collectors.toSet());

    Map<EntityAspectIdentifier, EntityAspect> batchGetResults = new HashMap<>();
    Iterators.partition(dbKeys.iterator(), MAX_KEYS_PER_QUERY)
        .forEachRemaining(
            batch ->
                batchGetResults.putAll(
                    aspectDao.batchGet(opContext, ImmutableSet.copyOf(batch), forUpdate)));
    return batchGetResults;
  }

  /*
   * When a user tries to fetch a negative version, we want to index most recent to least recent snapshots.
   * To do this, we want to fetch the maximum version and subtract the negative version from that. Since -1 represents
   * the maximum version, we need to add 1 to the final result.
   */
  private long calculateVersionNumber(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName,
      @Nonnull long version) {
    if (version < 0) {
      return aspectDao.getMaxVersion(opContext, urn.toString(), aspectName) + version + 1;
    }
    return version;
  }

  private Map<EntityAspectIdentifier, EnvelopedAspect> getEnvelopedAspects(
      @Nonnull OperationContext opContext, final Set<EntityAspectIdentifier> dbKeys) {
    final Map<EntityAspectIdentifier, EntityAspect> dbEntries =
        aspectDao.batchGet(opContext, dbKeys, false);

    List<SystemAspect> envelopedAspects =
        EntityUtils.toSystemAspects(opContext, opContext.getRetrieverContext(), dbEntries.values());

    return envelopedAspects.stream()
        .collect(
            Collectors.toMap(
                systemAspect ->
                    EntityAspectIdentifier.fromSystemEntityAspect(
                        (EntityAspect.EntitySystemAspect) systemAspect),
                systemAspect ->
                    ((EntityAspect.EntitySystemAspect) systemAspect).toEnvelopedAspects()));
  }

  // Max in-transaction scoped-retry passes over the conflicted subset. Kept separate from
  // ebeanMaxTransactionRetry (the OUTER whole-batch retry bound) so the two don't multiply into an
  // O(retry^2) worst case. No in-loop sleep: the loop is bounded and, on exhaustion, throws so the
  // OUTER retry applies backoff with the DB connection released — never sleeping while a connection
  // is checked out under the very hot-URN contention this targets.
  private static final int SCOPED_RETRY_MAX_ATTEMPTS = 3;

  /**
   * Result of one compute+persist pass ({@link #computeAndPersistWithinTransaction}) over a batch
   * (or a scoped sub-batch) on the optimistic-locking path. Carries the committed {@link
   * UpdateAspectResult}s that downstream retention / MCL consume, plus the per-MCP {@link
   * BatchWriteResult} that drives scoped retry.
   */
  private static final class ScopedComputeResult {
    private final List<ChangeMCP> changeMCPs;
    private final List<UpdateAspectResult> upsertResults;
    private final List<Pair<ChangeMCP, Set<AspectValidationException>>> failedUpsertResults;
    private final Map<String, Map<String, SystemAspect>> updatedLatestAspects;
    private final BatchWriteResult batchWriteResult;
    // Derived (urn, aspect) -> parent base URN(s) produced this pass. Drives branch-scoped retry (a
    // conflict on a derived node re-runs its parent, which re-derives it) and identifies which
    // committed keys are derived (Layer-2, ephemeral — never held in the double-commit guard).
    private final Map<Pair<Urn, String>, Set<Urn>> derivedToParents;

    private ScopedComputeResult(
        List<ChangeMCP> changeMCPs,
        List<UpdateAspectResult> upsertResults,
        List<Pair<ChangeMCP, Set<AspectValidationException>>> failedUpsertResults,
        Map<String, Map<String, SystemAspect>> updatedLatestAspects,
        BatchWriteResult batchWriteResult,
        Map<Pair<Urn, String>, Set<Urn>> derivedToParents) {
      this.changeMCPs = changeMCPs;
      this.upsertResults = upsertResults;
      this.failedUpsertResults = failedUpsertResults;
      this.updatedLatestAspects = updatedLatestAspects;
      this.batchWriteResult = batchWriteResult;
      this.derivedToParents = derivedToParents;
    }

    private static ScopedComputeResult empty(
        Map<String, Map<String, SystemAspect>> updatedLatestAspects,
        Map<Pair<Urn, String>, Set<Urn>> derivedToParents) {
      return new ScopedComputeResult(
          List.of(),
          new ArrayList<>(),
          new ArrayList<>(),
          updatedLatestAspects,
          new BatchWriteResult(List.of()),
          derivedToParents);
    }
  }

  /**
   * COMMITTED (urn, aspect) keys from a single compute pass, for cross-pass double-commit guarding.
   */
  @Nonnull
  static Set<Pair<Urn, String>> committedKeysOf(@Nonnull BatchWriteResult batchWriteResult) {
    return batchWriteResult.committedResults().stream()
        .map(result -> Pair.of(result.getUrn(), result.getAspectName()))
        .collect(Collectors.toSet());
  }

  /**
   * True when {@code writeItem}'s exact (urn, aspectName) already committed in an earlier pass of
   * this transaction and must not be re-persisted on a scoped retry. Keyed on (urn, aspect) — NOT
   * urn alone (which is how {@link #filterItemsForRecompute} scopes the sub-batch) — so a committed
   * sibling aspect is skipped while a conflicted sibling on the same URN is still retried.
   * Package-private for unit testing.
   */
  static boolean isAlreadyCommitted(
      @Nonnull Set<Pair<Urn, String>> committedKeys, @Nonnull ChangeMCP writeItem) {
    return committedKeys.contains(Pair.of(writeItem.getUrn(), writeItem.getAspectName()));
  }

  /**
   * (urn, aspect) keys of the given failed results, for cross-pass dedup of {@code
   * failedUpsertResults} on the scoped-retry path. Package-private for unit testing.
   */
  @Nonnull
  static Set<Pair<Urn, String>> failedKeysOf(
      @Nonnull List<Pair<ChangeMCP, Set<AspectValidationException>>> failedResults) {
    return failedResults.stream()
        .map(failed -> Pair.of(failed.getFirst().getUrn(), failed.getFirst().getAspectName()))
        .collect(Collectors.toUnmodifiableSet());
  }

  /**
   * Append only the failed results whose (urn, aspect) has not been recorded yet. A scoped-retry
   * sub-batch is scoped by URN, so an aspect that terminally fails validation is re-validated (and
   * re-fails) on every pass while its conflicting sibling is retried; deduping by (urn, aspect)
   * records that failure exactly once instead of once per pass (which on the consumer path would
   * emit duplicate dead-letter events). Package-private for unit testing.
   *
   * <p>Mutates both {@code accumulator} (appends the new failures) and {@code seenFailedKeys}
   * (records every incoming key).
   */
  static void appendNewFailedResults(
      @Nonnull List<Pair<ChangeMCP, Set<AspectValidationException>>> accumulator, // mutated
      @Nonnull List<Pair<ChangeMCP, Set<AspectValidationException>>> incoming,
      @Nonnull Set<Pair<Urn, String>> seenFailedKeys) { // mutated
    // Suppress only keys recorded in EARLIER passes. Snapshot seenFailedKeys before this pass so
    // that two distinct items sharing a (urn, aspect) WITHIN this pass are both kept — matching the
    // un-deduped first-pass behavior — while a key that already failed in a prior pass is dropped.
    // Dedup is keyed on (urn, aspect), not item identity, because the retry stamps a fresh traceId
    // each pass so a ChangeMCP's content/hashCode is not stable across passes; (urn, aspect) is the
    // only stable cross-pass key for the same logical failure.
    final Set<Pair<Urn, String>> priorPassKeys = new HashSet<>(seenFailedKeys);
    for (Pair<ChangeMCP, Set<AspectValidationException>> failed : incoming) {
      final Pair<Urn, String> key =
          Pair.of(failed.getFirst().getUrn(), failed.getFirst().getAspectName());
      if (!priorPassKeys.contains(key)) {
        accumulator.add(failed);
      }
      // Record unconditionally (no-op if already present) so a later pass sees this key as
      // prior-seen and suppresses a repeat of it.
      seenFailedKeys.add(key);
    }
  }

  /**
   * One compute+persist pass over {@code batch} within the already-open transaction: read latest ->
   * compute next versions -> run mutation / side-effect hooks (via {@code toUpsertBatchItems}) ->
   * CAS-persist each item. Conflicts are collected as data into the returned {@link
   * BatchWriteResult} rather than thrown, so the caller can retry only the conflicted branch.
   *
   * <p>Called for the full batch on the first pass and for a filtered sub-batch on each scoped
   * retry. Under optimistic locking a re-read here (same {@code READ_COMMITTED} txn) is expected to
   * observe the committed row of whichever writer won the CAS — this cross-transaction visibility
   * is the correctness assumption the concurrency IT must confirm on MySQL and PostgreSQL.
   *
   * <p>{@code failsOnRejection} comes from the input batch: {@code batch} is rebuilt from it and
   * doesn't carry it.
   */
  private ScopedComputeResult computeAndPersistWithinTransaction(
      @Nonnull OperationContext opContext,
      @Nullable TransactionContext txContext,
      @Nonnull AspectsBatch batch,
      boolean overwrite,
      @Nonnull Set<Pair<Urn, String>> committedKeys,
      boolean failsOnRejection) {

    final Map<String, Set<String>> urnAspects = batch.getUrnAspectsMap();

    // Opt-in per-(urn, aspect) write serialization (Postgres advisory lock), taken before the
    // read/CAS. Skipped when the pre-transaction write gate is engaged — the gate already
    // serializes
    // the same (urn, aspect) keys off-connection, so the advisory would be a redundant round trip.
    if (!writeGateEngaged()) {
      aspectDao.lockAspectsForWrite(opContext, urnAspects);
    }

    // read #1 — initial database state.
    final Map<String, Map<String, SystemAspect>> batchAspects =
        aspectDao.getLatestAspects(opContext, urnAspects, true);
    final Map<String, Map<String, SystemAspect>> updatedLatestAspects;

    // read #2 (potentially)
    final Map<String, Map<String, Long>> nextVersions =
        EntityUtils.calculateNextVersions(
            opContext, txContext, aspectDao, batchAspects, urnAspects);

    final BiFunction<ChangeMCP, SystemAspect, SystemAspect> databaseUpsert =
        (changeMCP, systemAspect) ->
            applyUpsert(
                changeMCP,
                systemAspect,
                aspectDao.getSystemAspectValidators(),
                aspectDao.getValidationConfig(),
                opContext,
                semanticNoOpComparator);

    // 1. Convert patches to full upserts 2. Run any entity/aspect level hooks 3. Capture derived
    // (urn, aspect) -> parent base URN(s) so a conflict on a derived MCP recomputes exactly its
    // parent's branch (which re-derives it) rather than all base URNs. Depth-1: current side
    // effects
    // (VersionSet / VersionProperties / Aliases) derive one level; a self-rewrite (parent ==
    // child)
    // is not a derivation and is skipped.
    final Map<Pair<Urn, String>, Set<Urn>> derivedToParents = new HashMap<>();
    Pair<Map<String, Set<String>>, List<ChangeMCP>> updatedItems =
        batch.toUpsertBatchItems(
            opContext,
            batchAspects,
            nextVersions,
            databaseUpsert,
            (parent, child) -> {
              if (!(parent.getUrn().equals(child.getUrn())
                  && parent.getAspectName().equals(child.getAspectName()))) {
                derivedToParents
                    .computeIfAbsent(
                        Pair.of(child.getUrn(), child.getAspectName()), k -> new HashSet<>())
                    .add(parent.getUrn());
              }
            });

    final List<ChangeMCP> changeMCPs;
    if (!updatedItems.getFirst().isEmpty()) {
      // These items are new items from side effects
      Map<String, Set<String>> sideEffects = updatedItems.getFirst();

      final Map<String, Map<String, Long>> updatedNextVersions;

      Map<String, Map<String, SystemAspect>> newLatestAspects =
          aspectDao.getLatestAspects(opContext, sideEffects, true);

      // merge
      updatedLatestAspects = AspectsBatch.merge(batchAspects, newLatestAspects);

      Map<String, Map<String, Long>> newNextVersions =
          EntityUtils.calculateNextVersions(
              opContext, txContext, aspectDao, updatedLatestAspects, updatedItems.getFirst());
      // merge
      updatedNextVersions = AspectsBatch.merge(nextVersions, newNextVersions);

      changeMCPs =
          updatedItems.getSecond().stream()
              .peek(
                  changeMCP -> {
                    // Add previous version to each side-effect
                    if (sideEffects
                        .getOrDefault(changeMCP.getUrn().toString(), Collections.emptySet())
                        .contains(changeMCP.getAspectName())) {

                      AspectsBatch.incrementBatchVersion(
                          changeMCP, updatedLatestAspects, updatedNextVersions, databaseUpsert);
                    }
                  })
              .collect(Collectors.toList());
    } else {
      changeMCPs = updatedItems.getSecond();
      updatedLatestAspects = batchAspects;
    }

    // No changes for this (sub-)batch: return an empty result. The caller decides rollback vs.
    // commit
    // from the aggregate across all passes.
    if (changeMCPs.isEmpty()) {
      return ScopedComputeResult.empty(updatedLatestAspects, derivedToParents);
    }

    // do final pre-commit checks with previous aspect value. Pass opContext as the
    // AuthorizationSession (4-arg overload) so in-transaction auth validators (e.g.
    // DomainWriteAuthorizationValidator) run on the scoped path exactly as on the full-batch path
    // —
    // the 3-arg overload passes a null session, which those validators treat as "skip auth".
    ValidationExceptionCollection exceptions =
        AspectsBatch.validatePreCommit(
            primaryRead(opContext), changeMCPs, opContext.getRetrieverContext(), opContext);

    List<Pair<ChangeMCP, Set<AspectValidationException>>> failedUpsertResults = new ArrayList<>();
    if (exceptions.hasFatalExceptions()) {
      // IF this is a client request/API request, or a batch that fails on rejection, we fail the
      // `transaction batch`
      if (opContext.getRequestContext() != null || failsOnRejection) {
        opContext
            .getMetricUtils()
            .ifPresent(
                metricUtils ->
                    metricUtils.increment(
                        EntityServiceImpl.class, "batch_request_validation_exception", 1));
        collectMetrics(opContext.getMetricUtils().orElse(null), exceptions);
        throw new ValidationException(exceptions);
      }

      opContext
          .getMetricUtils()
          .ifPresent(
              metricUtils ->
                  metricUtils.increment(
                      EntityServiceImpl.class, "batch_consumer_validation_exception", 1));
      log.error(
          "mce-consumer batch exceptions: {}",
          collectMetrics(opContext.getMetricUtils().orElse(null), exceptions));
      failedUpsertResults =
          exceptions
              .streamExceptions(changeMCPs.stream())
              .map(
                  writeItem ->
                      Pair.of(
                          writeItem,
                          exceptions.get(Pair.of(writeItem.getUrn(), writeItem.getAspectName()))))
              .collect(Collectors.toList());
    }

    // Database Upsert successfully validated results
    if (log.isDebugEnabled()) {
      log.debug(
          "Ingesting aspects batch to database: {}",
          AspectsBatch.toAbbreviatedString(changeMCPs, 2048));
    }

    final List<AspectWriteResult> writeResults = new ArrayList<>();
    final List<UpdateAspectResult> upsertResults = new ArrayList<>();

    // OL CAS batching: when active, eligible version-0 CAS UPDATEs are planned (not executed)
    // during
    // the loop and flushed as one JDBC batch afterwards, WITHIN this pass (so per-item conflict
    // results are known before scoped retry runs). Each processed item takes an ordered slot so the
    // deferred flush never reorders writeResults / upsertResults vs the sequential path.
    // Scoped retry is a hard prerequisite, not just OL: this method (and therefore the batch flush)
    // only runs on the scoped-retry compute path, and batching relies on per-item CONFLICT results
    // feeding scoped retry. With scoped retry off, batching stays disabled (writes go sequential).
    final boolean casBatchActive =
        aspectDao.isOptimisticLockingEnabled()
            && aspectDao.isScopedRetryEnabled()
            && aspectDao.isOptimisticWriteBatchEnabled();
    final List<ChangeMCP> orderedItems = new ArrayList<>();
    final List<AspectPersistResult> orderedResults = new ArrayList<>();
    final List<PendingCasWrite> pendingBatch = new ArrayList<>();
    // (urn, aspect) pairs that appear more than once in this pass must NOT be batched: today's
    // sequential invariant is that an earlier write advances the in-memory latest state before a
    // later write to the same pair computes its CAS. Batching defers the flush past the loop, which
    // would invert that ordering — so detect duplicates up front and route ALL their occurrences
    // through the sequential path.
    final Set<Pair<Urn, String>> batchExcludedKeys =
        casBatchActive
            ? exceptions
                .streamSuccessful(changeMCPs.stream())
                .collect(
                    Collectors.groupingBy(
                        it -> Pair.of(it.getUrn(), it.getAspectName()), Collectors.counting()))
                .entrySet()
                .stream()
                .filter(e -> e.getValue() > 1)
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet())
            : Set.of();

    final Map<Pair<String, String>, Integer> maxVersionsByRetentionKey =
        resolveMaxVersionsToKeep(opContext, exceptions.streamSuccessful(changeMCPs.stream()));

    for (ChangeMCP writeItem :
        exceptions.streamSuccessful(changeMCPs.stream()).collect(Collectors.toList())) {

      // Already committed in an earlier pass of this transaction (a sibling aspect of a URN that
      // had
      // another aspect conflict). Skip entirely — no re-CAS, no result, no writeResults entry —
      // so we
      // never double-commit / double-emit it. committedKeys is empty on the first pass and on the
      // OL-
      // off path, so this is a no-op there.
      if (isAlreadyCommitted(committedKeys, writeItem)) {
        continue;
      }

      // Latest aspect after possible in-memory mutation
      final SystemAspect latestAspect =
          updatedLatestAspects
              .getOrDefault(writeItem.getUrn().toString(), Map.of())
              .get(writeItem.getAspectName());

      // eliminate unneeded writes within a batch if the latest aspect doesn't match this
      // ChangeMCP
      if (isObsoleteWrite(latestAspect, writeItem)) {
        log.debug(
            "Skipping obsolete write: urn: {} aspect: {} version: {}",
            writeItem.getUrn(),
            writeItem.getAspectName(),
            writeItem.getSystemMetadata().getVersion());
        continue;
      }

      /*
        This condition is specifically for an older conditional write ingestAspectIfNotPresent()
        overwrite is always true otherwise
      */
      if (overwrite || latestAspect == null || latestAspect.getDatabaseAspect().isEmpty()) {
        try {
          final Pair<Urn, String> key = Pair.of(writeItem.getUrn(), writeItem.getAspectName());
          final int maxVersionsToKeep = maxVersionsByRetentionKey.get(retentionKey(writeItem));
          if (casBatchActive
              && latestAspect != null
              && latestAspect.getDatabaseAspect().isPresent()
              && !batchExcludedKeys.contains(key)) {
            // Plan the version-0 write WITHOUT executing it, so eligible CAS UPDATEs flush as one
            // batch after the loop. applyUpsert may still throw a size exception here, handled
            // below
            // exactly as the sequential path.
            SystemAspect upsertAspect =
                applyUpsert(
                    writeItem,
                    latestAspect,
                    aspectDao.getSystemAspectValidators(),
                    aspectDao.getValidationConfig(),
                    opContext,
                    semanticNoOpComparator);
            ConditionalWritePlan plan =
                aspectDao.planConditionalWrite(
                    opContext, latestAspect, upsertAspect, maxVersionsToKeep);
            if (plan.getKind() == ConditionalWritePlan.Kind.ELIGIBLE_CAS) {
              pendingBatch.add(
                  new PendingCasWrite(
                      orderedItems.size(),
                      writeItem,
                      latestAspect,
                      upsertAspect,
                      plan,
                      maxVersionsToKeep));
              orderedItems.add(writeItem);
              orderedResults.add(null); // filled after the batch flush
            } else {
              // NOOP / INSERT_NEW / LEGACY: execute inline through the shared execute path (no
              // re-plan), producing a result identical to the sequential path.
              ConditionalSaveResult cond =
                  aspectDao.executePlannedWrite(
                      opContext, txContext, latestAspect, upsertAspect, maxVersionsToKeep, plan);
              orderedItems.add(writeItem);
              orderedResults.add(
                  toScopedPersistResult(opContext, writeItem, latestAspect, upsertAspect, cond));
            }
          } else {
            // Sequential path: OL off, batching off, non-eligible latest (v0 insert), or a
            // duplicate
            // (urn, aspect) whose earlier write must advance in-memory state before this one's CAS.
            orderedItems.add(writeItem);
            orderedResults.add(
                ingestAspectToLocalDBScoped(
                    opContext, txContext, writeItem, latestAspect, maxVersionsToKeep));
          }
        } catch (com.linkedin.metadata.entity.validation.AspectSizeExceededException e) {
          // Convert to AspectValidationException for uniform batch handling
          AspectValidationException validationException =
              AspectValidationException.forItem(
                  writeItem,
                  String.format(
                      "Aspect size validation failed at %s: %d bytes exceeds threshold of %d bytes",
                      e.getValidationPoint(), e.getActualSize(), e.getThreshold()),
                  e);

          // API requests and batches that fail on rejection: fail entire batch immediately
          // Kafka consumers: collect exception and continue
          if (opContext.getRequestContext() != null || failsOnRejection) {
            ValidationExceptionCollection sizeExceptions =
                ValidationExceptionCollection.newCollection();
            sizeExceptions.addException(validationException);
            throw new ValidationException(sizeExceptions);
          } else {
            exceptions.addException(validationException);
            // Exclude from successful results
          }
        }
      }
    }

    // Flush the collected version-0 CAS batch once, WITHIN this pass, then fill each pending item's
    // result so scoped retry sees per-item conflicts. A thrown PersistenceException (ambiguous /
    // driver error) propagates to runInTransactionWithRetry -> whole-txn rollback + retry.
    if (!pendingBatch.isEmpty()) {
      if (pendingBatch.size() >= aspectDao.getOptimisticWriteBatchMinSize()) {
        // Chunk so a single executeBatch never exceeds the driver packet / heap bound on a large
        // ingest — each item carries full metadata + systemMetadata payloads (KB–MB), so the write
        // batch is packet-limited, unlike the read-side IN-clause knob (queryKeysCountForBatch)
        // which
        // is optimizer-memory-limited on tiny keys. All chunks share this one transaction, so a
        // thrown ambiguous/driver error still rolls back every chunk. Not operator-tunable by
        // design.
        for (List<PendingCasWrite> chunk : Lists.partition(pendingBatch, CAS_BATCH_MAX_CHUNK)) {
          List<ConditionalUpdateResult> outcomes =
              aspectDao.updateAspectsConditionalBatch(
                  opContext,
                  txContext,
                  chunk.stream()
                      .map(
                          p ->
                              new ConditionalAspectUpdate(
                                  p.upsertAspect, p.plan.getExpectedVersion()))
                      .collect(Collectors.toList()));
          for (int i = 0; i < chunk.size(); i++) {
            PendingCasWrite p = chunk.get(i);
            if (outcomes.get(i) == ConditionalUpdateResult.UPDATED) {
              // Winner: apply the deferred version-N history row, then build the committed result
              // from the written content (version-0 row, databaseAspectRowVersion 0) — identical to
              // what the sequential CAS produces.
              Optional<EntityAspect> versionN =
                  aspectDao.applyConditionalHistory(opContext, txContext, p.plan);
              orderedResults.set(
                  p.slot,
                  buildScopedPersistResult(
                      opContext,
                      p.writeItem,
                      p.latestAspect,
                      p.upsertAspect,
                      Optional.of(p.upsertAspect.asLatest()),
                      versionN));
            } else {
              orderedResults.set(p.slot, AspectPersistResult.conflict());
            }
          }
        }
      } else {
        // Below the batching threshold: run the collected eligible items sequentially through the
        // same execute path, avoiding batch overhead for tiny batches.
        for (PendingCasWrite p : pendingBatch) {
          ConditionalSaveResult cond =
              aspectDao.executePlannedWrite(
                  opContext,
                  txContext,
                  p.latestAspect,
                  p.upsertAspect,
                  p.maxVersionsToKeep,
                  p.plan);
          orderedResults.set(
              p.slot,
              toScopedPersistResult(opContext, p.writeItem, p.latestAspect, p.upsertAspect, cond));
        }
      }
    }

    // Materialize writeResults / upsertResults in original item order (batched winners included).
    for (int i = 0; i < orderedItems.size(); i++) {
      ChangeMCP writeItem = orderedItems.get(i);
      AspectPersistResult persistResult = orderedResults.get(i);
      switch (persistResult.getOutcome()) {
        case COMMITTED:
          UpdateAspectResult committed =
              persistResult.getResult().toBuilder().request(writeItem).build();
          upsertResults.add(committed);
          writeResults.add(
              AspectWriteResult.committed(
                  writeItem.getUrn(),
                  writeItem.getAspectName(),
                  committed.getDatabaseAspectRowVersion() == null
                      ? 0L
                      : committed.getDatabaseAspectRowVersion()));
          break;
        case CONFLICT:
          writeResults.add(
              AspectWriteResult.conflict(writeItem.getUrn(), writeItem.getAspectName()));
          break;
        case NOOP:
        default:
          writeResults.add(AspectWriteResult.noop(writeItem.getUrn(), writeItem.getAspectName()));
          break;
      }
    }

    return new ScopedComputeResult(
        changeMCPs,
        upsertResults,
        failedUpsertResults,
        updatedLatestAspects,
        new BatchWriteResult(writeResults),
        derivedToParents);
  }

  /**
   * Max CAS updates per {@code executeBatch} call. Bounds the JDBC packet + driver param buffer on
   * a large ingest (each item carries full metadata payloads). Hardcoded, not operator-tunable: the
   * write batch is packet-limited, a different bound from the read-side {@code
   * queryKeysCountForBatch} (optimizer memory on tiny keys), so reusing that knob would be wrong.
   * 100 balances round-trip savings against packet size; revisit only if a deployment proves it
   * needs tuning.
   */
  private static final int CAS_BATCH_MAX_CHUNK = 100;

  /**
   * A version-0 CAS write planned during the persist loop and deferred to the single batched flush.
   * {@code slot} is the item's index in the ordered result list, so the per-row batch outcome fills
   * the correct position and writeResults / upsertResults order matches the sequential path.
   */
  private static final class PendingCasWrite {
    final int slot;
    final ChangeMCP writeItem;
    final SystemAspect latestAspect;
    final SystemAspect upsertAspect;
    final ConditionalWritePlan plan;
    final int maxVersionsToKeep;

    PendingCasWrite(
        int slot,
        ChangeMCP writeItem,
        SystemAspect latestAspect,
        SystemAspect upsertAspect,
        ConditionalWritePlan plan,
        int maxVersionsToKeep) {
      this.slot = slot;
      this.writeItem = writeItem;
      this.latestAspect = latestAspect;
      this.upsertAspect = upsertAspect;
      this.plan = plan;
      this.maxVersionsToKeep = maxVersionsToKeep;
    }
  }

  /**
   * The base URNs to recompute for a batch of conflicts, scoped to whole branches. Each conflicted
   * {@code (urn, aspect)} contributes: its <b>parent base URN(s)</b> if it is a derived (Layer-2)
   * key (from {@code derivedToParents}) — re-running the parent re-derives the whole branch — or
   * its own URN if it is a base (Layer-1) input. With no in-transaction side effects this reduces
   * to exactly the conflicted base URNs. Package-private for unit testing.
   */
  @Nonnull
  static Set<Urn> branchScopedRecompute(
      @Nonnull BatchWriteResult batchWriteResult,
      @Nonnull Map<Pair<Urn, String>, Set<Urn>> derivedToParents) {
    Set<Urn> recompute = new HashSet<>();
    for (AspectWriteResult result : batchWriteResult.getResults()) {
      if (result.getOutcome() == AspectWriteOutcome.CONFLICT) {
        Set<Urn> parents = derivedToParents.get(Pair.of(result.getUrn(), result.getAspectName()));
        if (parents != null) {
          recompute.addAll(parents); // derived conflict -> recompute its parent base(s)
        } else {
          recompute.add(result.getUrn()); // base conflict -> recompute itself
        }
      }
    }
    return recompute;
  }

  /**
   * Selects the input items belonging to the URNs being recomputed on a scoped retry. Filtering is
   * by URN (not by {@code (urn, aspect)}) so that <b>all</b> of a recomputed URN's aspects go into
   * the sub-batch together — preserving per-URN atomicity — and no aspect of a non-conflicted URN
   * is touched. Package-private for unit testing.
   */
  @Nonnull
  static List<BatchItem> filterItemsForRecompute(
      @Nonnull Collection<? extends BatchItem> items, @Nonnull Set<Urn> recomputeUrns) {
    return items.stream()
        .filter(item -> recomputeUrns.contains(item.getUrn()))
        .collect(Collectors.toList());
  }

  /**
   * @param txContext Transaction context, keeps track of retries, exceptions etc.
   * @param writeItem The aspect being written
   * @param latestAspect The aspect as it exists in the database or was created/updated as part of
   *     the batch.
   * @param maxVersionsToKeep retention-driven max version count for this aspect
   * @return result object
   */
  @Nonnull
  private AspectPersistResult ingestAspectToLocalDBScoped(
      @Nonnull OperationContext opContext,
      @Nullable TransactionContext txContext,
      @Nonnull final ChangeMCP writeItem,
      @Nullable SystemAspect latestAspect,
      int maxVersionsToKeep) {

    SystemAspect upsertAspect =
        applyUpsert(
            writeItem,
            latestAspect,
            aspectDao.getSystemAspectValidators(),
            aspectDao.getValidationConfig(),
            opContext,
            semanticNoOpComparator);

    // save to database
    if (aspectDao.isOptimisticLockingEnabled()) {
      ConditionalSaveResult cond =
          aspectDao.saveLatestAspectConditional(
              opContext, txContext, latestAspect, upsertAspect, maxVersionsToKeep);
      return toScopedPersistResult(opContext, writeItem, latestAspect, upsertAspect, cond);
    }

    Pair<Optional<EntityAspect>, Optional<EntityAspect>> result =
        aspectDao.saveLatestAspect(
            opContext, txContext, latestAspect, upsertAspect, maxVersionsToKeep);
    return buildScopedPersistResult(
        opContext, writeItem, latestAspect, upsertAspect, result.getSecond(), result.getFirst());
  }

  /**
   * Resolve the retention-driven max version count once per distinct (entity type, aspect). Call
   * this before queuing the batch's writes: a retention cache miss runs a query in the open
   * transaction, and that query flushes any queued writes.
   */
  @Nonnull
  private Map<Pair<String, String>, Integer> resolveMaxVersionsToKeep(
      @Nonnull OperationContext opContext, @Nonnull Stream<ChangeMCP> writeItems) {
    final Map<Pair<String, String>, Integer> maxVersions = new HashMap<>();
    writeItems
        .map(EntityServiceImpl::retentionKey)
        .distinct()
        .forEach(
            key ->
                maxVersions.put(
                    key, resolveMaxVersionsToKeep(opContext, key.getFirst(), key.getSecond())));
    return maxVersions;
  }

  @Nonnull
  private static Pair<String, String> retentionKey(@Nonnull ChangeMCP writeItem) {
    return Pair.of(writeItem.getUrn().getEntityType(), writeItem.getAspectName());
  }

  /**
   * {@code <= 1} means do not write a new history row (version != 0); the version-0 row is still
   * updated. When retention service is not enabled, retain only the current version (1).
   */
  private int resolveMaxVersionsToKeep(
      @Nonnull OperationContext opContext, @Nonnull String entityType, @Nonnull String aspectName) {
    int maxVersionsToKeep = 1;
    if (retentionService != null) {
      try {
        maxVersionsToKeep =
            retentionService.getMaxVersionsToKeepForWrite(opContext, entityType, aspectName);
      } catch (PersistenceException e) {
        // The lookup shares the write transaction, so this can be a failed flush of queued writes.
        // Let runInTransactionWithRetry roll back and retry rather than commit without them.
        throw e;
      } catch (Exception e) {
        log.warn(
            "Failed to resolve retention for entityType={} aspect={}, retaining only current version",
            entityType,
            aspectName,
            e);
      }
    }
    if (maxVersionsToKeep <= 1) {
      log.debug(
          "No version history for entityType={} aspect={} (maxVersions={})",
          entityType,
          aspectName,
          maxVersionsToKeep);
    }
    return maxVersionsToKeep;
  }

  /**
   * Map an OL {@link ConditionalSaveResult} to an {@link AspectPersistResult}. Shared by the
   * sequential persist path and the batched persist path's non-eligible (NOOP / INSERT / LEGACY)
   * items, so both produce identical results.
   */
  @Nonnull
  private AspectPersistResult toScopedPersistResult(
      @Nonnull OperationContext opContext,
      @Nonnull ChangeMCP writeItem,
      @Nullable SystemAspect latestAspect,
      @Nonnull SystemAspect upsertAspect,
      @Nonnull ConditionalSaveResult cond) {
    switch (cond.getOutcome()) {
      case SKIPPED_NOOP:
        // Aspect + system metadata unchanged: a legitimate no-op, never a conflict — do not retry.
        return AspectPersistResult.noop();
      case CONFLICT:
        // Conflict is data, not control flow: the persist loop collects it into a BatchWriteResult
        // and recomputes only the conflicted URN's branch. (The version-0 insert race still
        // surfaces
        // as OptimisticLockConflictException from the DAO, aborting + re-driving the whole txn.)
        return AspectPersistResult.conflict();
      case UPDATED:
      default:
        return buildScopedPersistResult(
            opContext,
            writeItem,
            latestAspect,
            upsertAspect,
            cond.getUpdated(),
            cond.getInserted());
    }
  }

  /**
   * Build the {@link AspectPersistResult} for a successful version-0 write from its {@code
   * version0} (updated row) and optional {@code versionN} (history row). Shared by the sequential
   * path, the OL non-batched path, and the batched winner path — only the inputs differ between
   * them, so the result construction cannot drift.
   */
  @Nonnull
  private AspectPersistResult buildScopedPersistResult(
      @Nonnull OperationContext opContext,
      @Nonnull ChangeMCP writeItem,
      @Nullable SystemAspect latestAspect,
      @Nonnull SystemAspect upsertAspect,
      @Nonnull Optional<EntityAspect> version0,
      @Nonnull Optional<EntityAspect> versionN) {
    UpdateAspectResult updateResult =
        version0
            .map(
                updatedAspect -> {
                  // For subsequent updates to the same row, record version persisted
                  if (latestAspect != null) {
                    latestAspect.setDatabaseAspect(upsertAspect);
                  }

                  // metrics
                  aspectDao.incrementWriteMetrics(
                      opContext,
                      writeItem.getAspectName(),
                      1,
                      updatedAspect.getMetadata().getBytes().length
                          + versionN.map(n -> n.getMetadata().getBytes().length).orElse(0));

                  return UpdateAspectResult.builder()
                      .urn(writeItem.getUrn())
                      .oldValue(writeItem.getPreviousRecordTemplate())
                      .newValue(persistedAspectValue(writeItem, upsertAspect))
                      .semanticNoOp(writeItem.isSemanticNoOp())
                      .oldSystemMetadata(
                          writeItem.getPreviousSystemAspect() == null
                              ? null
                              : writeItem.getPreviousSystemAspect().getSystemMetadata())
                      .newSystemMetadata(writeItem.getSystemMetadata())
                      .operation(MetadataAuditOperation.UPDATE)
                      .auditStamp(writeItem.getAuditStamp())
                      .maxVersion(versionN.map(EntityAspect::getVersion).orElse(0L))
                      .databaseAspectRowVersion(updatedAspect.getVersion())
                      .build();
                })
            .orElse(null);

    // A legacy no-op (saveLatestAspect skipped the version-0 update) yields no UpdateAspectResult;
    // surface it as NOOP so the persist loop treats it identically to today (excluded from upserts,
    // never retried) rather than as a committed write.
    return updateResult == null
        ? AspectPersistResult.noop()
        : AspectPersistResult.committed(updateResult);
  }

  /**
   * Full-batch (optimistic-locking base) persist of a single aspect. On the OL path a CONFLICT is
   * thrown as {@link OptimisticLockConflictException} so it propagates out of the transaction
   * lambda to {@link AspectDao#runInTransactionWithRetry}, which re-runs the WHOLE batch. A
   * legitimate SKIPPED_NOOP returns {@code null} (excluded from upserts, never retried). With OL
   * off this calls {@code saveLatestAspect} exactly as the legacy path. This is the method the
   * full-batch else-branch of {@link #ingestAspectsToLocalDB} uses; the scoped path uses {@link
   * #ingestAspectToLocalDBScoped} instead (conflict-as-data).
   *
   * @param txContext Transaction context, keeps track of retries, exceptions etc.
   * @param writeItem The aspect being written
   * @param latestAspect The aspect as it exists in the database or was created/updated as part of
   *     the batch.
   * @param maxVersionsToKeep retention-driven max version count for this aspect
   * @return result object, or {@code null} for a no-op
   */
  private UpdateAspectResult ingestAspectToLocalDB(
      @Nonnull OperationContext opContext,
      @Nullable TransactionContext txContext,
      @Nonnull final ChangeMCP writeItem,
      @Nullable SystemAspect latestAspect,
      int maxVersionsToKeep) {

    SystemAspect upsertAspect =
        applyUpsert(
            writeItem,
            latestAspect,
            aspectDao.getSystemAspectValidators(),
            aspectDao.getValidationConfig(),
            opContext,
            semanticNoOpComparator);

    // save to database
    final Optional<EntityAspect> versionN;
    final Optional<EntityAspect> version0;
    if (aspectDao.isOptimisticLockingEnabled()) {
      ConditionalSaveResult result =
          aspectDao.saveLatestAspectConditional(
              opContext, txContext, latestAspect, upsertAspect, maxVersionsToKeep);
      switch (result.getOutcome()) {
        case SKIPPED_NOOP:
          return null;
        case CONFLICT:
          throw new OptimisticLockConflictException(
              String.format(
                  "Optimistic lock conflict on urn=%s aspect=%s: version-0 row changed since read",
                  writeItem.getUrn(), writeItem.getAspectName()));
        case UPDATED:
        default:
          versionN = result.getInserted();
          version0 = result.getUpdated();
      }
    } else {
      Pair<Optional<EntityAspect>, Optional<EntityAspect>> result =
          aspectDao.saveLatestAspect(
              opContext, txContext, latestAspect, upsertAspect, maxVersionsToKeep);
      versionN = result.getFirst();
      version0 = result.getSecond();
    }

    return version0
        .map(
            updatedAspect -> {
              // For subsequent updates to the same row, record version persisted
              if (latestAspect != null) {
                latestAspect.setDatabaseAspect(upsertAspect);
              }

              // metrics
              aspectDao.incrementWriteMetrics(
                  opContext,
                  writeItem.getAspectName(),
                  1,
                  updatedAspect.getMetadata().getBytes().length
                      + versionN.map(n -> n.getMetadata().getBytes().length).orElse(0));

              return UpdateAspectResult.builder()
                  .urn(writeItem.getUrn())
                  .oldValue(writeItem.getPreviousRecordTemplate())
                  .newValue(persistedAspectValue(writeItem, upsertAspect))
                  .semanticNoOp(writeItem.isSemanticNoOp())
                  .oldSystemMetadata(
                      writeItem.getPreviousSystemAspect() == null
                          ? null
                          : writeItem.getPreviousSystemAspect().getSystemMetadata())
                  .newSystemMetadata(writeItem.getSystemMetadata())
                  .operation(MetadataAuditOperation.UPDATE)
                  .auditStamp(writeItem.getAuditStamp())
                  .maxVersion(versionN.map(EntityAspect::getVersion).orElse(0L))
                  .databaseAspectRowVersion(updatedAspect.getVersion())
                  .build();
            })
        .orElse(null);
  }

  /**
   * Semantic no-ops persist the previously stored body. The MCL and retention result must describe
   * that body, not the incoming clock stamp that was ignored.
   */
  @Nonnull
  private static RecordTemplate persistedAspectValue(
      @Nonnull ChangeMCP writeItem, @Nonnull SystemAspect upsertAspect) {
    if (writeItem.isSemanticNoOp() && upsertAspect.getRecordTemplate() != null) {
      return upsertAspect.getRecordTemplate();
    }
    return writeItem.getRecordTemplate();
  }

  private static boolean shouldAspectEmitChangeLog(@Nonnull final AspectSpec aspectSpec) {
    final List<RelationshipFieldSpec> relationshipFieldSpecs =
        aspectSpec.getRelationshipFieldSpecs();
    return relationshipFieldSpecs.stream().anyMatch(RelationshipFieldSpec::isLineageRelationship);
  }

  private static void conditionalLogLevel(@Nullable TransactionContext txContext, String message) {
    if (txContext != null && txContext.getFailedAttempts() > 1) {
      log.warn(message);
    } else {
      log.debug(message);
    }
  }

  /**
   * Write-path checks must see primary. A lagging replica can hide a row that was just committed.
   */
  private static OperationContext primaryRead(@Nonnull OperationContext opContext) {
    return opContext.withReadPreference(ReadPreference.PRIMARY);
  }

  /** Mutable holder for propertyDefinition captured inside a transaction lambda. */
  private static final class PropertyDefinitionBeforeHardDelete {
    private RecordTemplate definition;
    private SystemMetadata metadata;
  }

  /** Mutable holder for dataProductProperties captured inside a transaction lambda. */
  private static final class DataProductPropertiesBeforeHardDelete {
    private RecordTemplate properties;
    private SystemMetadata metadata;
  }
}
