package com.linkedin.metadata.service;

import static com.linkedin.metadata.Constants.DEFAULT_RUN_ID;
import static com.linkedin.metadata.authorization.ApiOperation.DELETE;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;
import static com.linkedin.metadata.utils.metrics.LongRunningOperationMetrics.TAG_OPERATION;
import static com.linkedin.metadata.utils.metrics.LongRunningOperationMetrics.TAG_PHASE;

import com.datahub.authentication.AuthenticationException;
import com.datahub.authorization.AuthUtil;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.execution.ExecutionRequestResult;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.config.SystemMetadataServiceConfig;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RollbackRunResult;
import com.linkedin.metadata.key.ExecutionRequestKey;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.run.AspectRowSummaryArray;
import com.linkedin.metadata.run.RollbackResponse;
import com.linkedin.metadata.run.UnsafeEntityInfo;
import com.linkedin.metadata.run.UnsafeEntityInfoArray;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.LongRunningOperationMetrics;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.timeseries.DeleteAspectValuesResult;
import io.datahubproject.metadata.context.OperationContext;
import io.micrometer.core.instrument.Tags;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/** Extracts logic historically in the Restli service which acts across multiple services */
@Slf4j
@AllArgsConstructor
public class RollbackService {
  public static final String ROLLING_BACK_STATUS = "ROLLING_BACK";
  public static final String ROLLED_BACK_STATUS = "ROLLED_BACK";
  public static final String ROLLBACK_FAILED_STATUS = "ROLLBACK_FAILED";

  public static final int DEFAULT_UNSAFE_ENTITIES_PAGE_SIZE = 1000000;
  public static final int ELASTIC_BATCH_DELETE_SLEEP_SEC = 5;

  static final String METRIC_PREFIX = "datahub.ingestion.rollback";
  static final String OPERATION_TYPE = "ingestionRollback";
  static final String PHASE_DRY_RUN = "dry_run";
  static final String PHASE_EXECUTE = "execute";

  private final EntityService<?> entityService;
  private final SystemMetadataService systemMetadataService;
  private final TimeseriesAspectService timeseriesAspectService;
  private final SystemMetadataServiceConfig systemMetadataServiceConfig;
  @Nullable private final IngestionRollbackDispatcher dispatcher;

  public List<AspectRowSummary> rollbackTargetAspects(
      @Nonnull OperationContext opContext, @Nonnull String runId, boolean hardDelete) {
    return systemMetadataService.findByRunIdAfter(
        opContext,
        runId,
        hardDelete,
        null,
        systemMetadataServiceConfig.getLimit().getResults().getApiDefault());
  }

  public RollbackResponse rollbackIngestion(
      @Nonnull OperationContext opContext,
      @Nonnull String runId,
      boolean dryRun,
      boolean hardDelete,
      Authorizer authorizer)
      throws AuthenticationException {

    if (runId.equals(DEFAULT_RUN_ID)) {
      throw new IllegalArgumentException(
          String.format(
              "%s is a default run-id provided for non labeled ingestion runs. You cannot delete using this reserved run-id",
              runId));
    }

    final LongRunningOperationMetrics metrics =
        LongRunningOperationMetrics.begin(
            opContext.getMetricUtils().orElse(null),
            METRIC_PREFIX,
            Tags.of(
                TAG_OPERATION, OPERATION_TYPE, TAG_PHASE, dryRun ? PHASE_DRY_RUN : PHASE_EXECUTE));

    try {
      // With a dispatcher the run is marked only when it rolls back here; a handed-off rollback is
      // marked by the process that runs it, and a refused one (the same run already rolling back)
      // leaves the running one's status alone.
      if (!dryRun && dispatcher == null) {
        updateExecutionRequestStatus(opContext, runId, ROLLING_BACK_STATUS);
      }

      List<AspectRowSummary> aspectRowsToDelete =
          rollbackTargetAspects(opContext, runId, hardDelete);
      if (!isAuthorized(opContext, aspectRowsToDelete)) {
        throw new AuthenticationException("User is NOT unauthorized to delete entities.");
      }

      log.info("found {} rows to delete...", stringifyRowCount(aspectRowsToDelete.size()));
      if (dryRun) {
        // Rows of entity types or aspects this registry doesn't know (written by a newer version
        // before a rollback) are skipped by the rollback, so they don't count as reverted.
        final List<AspectRowSummary> revertibleRows =
            aspectRowsToDelete.stream()
                .filter(row -> !isUnknownToRegistry(opContext, row))
                .collect(Collectors.toList());

        final Map<Boolean, List<AspectRowSummary>> aspectsSplitByIsKeyAspects =
            revertibleRows.stream()
                .collect(Collectors.partitioningBy(AspectRowSummary::isKeyAspect));

        final List<AspectRowSummary> keyAspects = aspectsSplitByIsKeyAspects.get(true);

        long entitiesDeleted = keyAspects.size();
        long aspectsReverted = revertibleRows.size();

        final long affectedEntities =
            revertibleRows.stream()
                .collect(Collectors.groupingBy(AspectRowSummary::getUrn))
                .keySet()
                .size();

        final AspectRowSummaryArray rowSummaries =
            new AspectRowSummaryArray(
                aspectRowsToDelete.subList(0, Math.min(100, aspectRowsToDelete.size())));

        // If we are soft deleting, remove key aspects from count of aspects being deleted
        if (!hardDelete) {
          aspectsReverted -= keyAspects.size();
          rowSummaries.removeIf(AspectRowSummary::isKeyAspect);
        }
        // Compute the aspects that exist referencing the key aspects we are deleting
        final List<AspectRowSummary> affectedAspectsList =
            keyAspects.stream()
                .map(
                    (AspectRowSummary urn) ->
                        systemMetadataService.findByUrn(
                            opContext,
                            urn.getUrn(),
                            false,
                            0,
                            systemMetadataServiceConfig.getLimit().getResults().getApiDefault()))
                .flatMap(List::stream)
                .filter(
                    row ->
                        !row.getRunId().equals(runId)
                            && !row.isKeyAspect()
                            && !row.getAspectName().equals(Constants.STATUS_ASPECT_NAME))
                .collect(Collectors.toList());

        long unsafeEntitiesCount =
            affectedAspectsList.stream()
                .collect(Collectors.groupingBy(AspectRowSummary::getUrn))
                .keySet()
                .size();
        // Same as the execute path: a hard rollback keeps an entity another run wrote to (the
        // unsafe ones), so it would delete only the rest. A soft rollback hides them all.
        if (hardDelete) {
          entitiesDeleted -= unsafeEntitiesCount;
        }
        final Set<String> unsafeUrns =
            affectedAspectsList.stream().map(AspectRowSummary::getUrn).collect(Collectors.toSet());
        final Set<String> deletedUrns =
            hardDelete
                ? keyAspects.stream()
                    .map(AspectRowSummary::getUrn)
                    .filter(urn -> !unsafeUrns.contains(urn))
                    .collect(Collectors.toSet())
                : Set.of();

        final List<UnsafeEntityInfo> unsafeEntityInfos =
            affectedAspectsList.stream()
                .map(AspectRowSummary::getUrn)
                .distinct()
                .map(
                    urn -> {
                      UnsafeEntityInfo unsafeEntityInfo = new UnsafeEntityInfo();
                      unsafeEntityInfo.setUrn(urn);
                      return unsafeEntityInfo;
                    })
                // Return at most 1 million rows
                .limit(DEFAULT_UNSAFE_ENTITIES_PAGE_SIZE)
                .collect(Collectors.toList());

        metrics.recordRows(aspectRowsToDelete.size());
        metrics.recordPage();

        return withAspectsLeftInPlace(
            new RollbackResponse()
                .setAspectsReverted(aspectsReverted)
                .setEntitiesAffected(affectedEntities)
                .setEntitiesDeleted(entitiesDeleted)
                .setUnsafeEntitiesCount(unsafeEntitiesCount)
                .setUnsafeEntities(new UnsafeEntityInfoArray(unsafeEntityInfos))
                .setAspectRowSummaries(rowSummaries),
            leftInPlace(unknownToRegistryByUrn(opContext, aspectRowsToDelete), deletedUrns));
      }

      if (dispatcher != null) {
        if (dispatcher.dispatch(opContext, runId, hardDelete)) {
          // Not marked here: written after the hand-off, it could land after the other process's
          // end status and leave the run ROLLING_BACK.
          log.info("Rollback of run {} handed off; it runs in another process", runId);
          return handedOff();
        }
        updateExecutionRequestStatus(opContext, runId, ROLLING_BACK_STATUS);
      }

      RollbackRunResult rollbackRunResult =
          entityService.rollbackRun(opContext, aspectRowsToDelete, runId, hardDelete);
      final List<AspectRowSummary> deletedRows = rollbackRunResult.getRowsRolledBack();
      // rollbackRun skips rows of entity types or aspects this registry doesn't know; they stay in
      // place for the newer version and are reported, since the run is still marked rolled back.
      final Map<String, Long> unknownByUrn = unknownToRegistryByUrn(opContext, aspectRowsToDelete);
      int rowsDeletedFromEntityDeletion = rollbackRunResult.getRowsDeletedFromEntityDeletion();
      recordRollbackPage(metrics, rollbackRunResult);
      // Side effect writes held back because a page was about to remove their target. The target
      // can be on a later page, so they are replayed only once every page has run.
      final List<MCPItem> droppedSideEffects = new ArrayList<>();
      addDroppedSideEffects(droppedSideEffects, rollbackRunResult);

      // Accumulate key aspects across all pages. Master only kept the last page, which undercounted
      // entitiesDeleted and made affected/unsafe entity math depend on the final page only.
      final List<AspectRowSummary> allKeyAspects = new ArrayList<>();
      // Key rows of types this registry doesn't know are skipped, so they aren't deleted entities.
      aspectRowsToDelete.stream()
          .filter(row -> row.isKeyAspect() && !isUnknownToRegistry(opContext, row))
          .forEach(allKeyAspects::add);

      // Page through the run's rows once, in (urn, aspect) order, each page starting after the
      // last row of the one before. Rows left in place (an entity kept because others wrote to it)
      // keep this run's id in the index; re-reading from the start would return them forever.
      while (aspectRowsToDelete.size()
          >= systemMetadataServiceConfig.getLimit().getResults().getApiDefault()) {
        pauseBetweenPages();
        aspectRowsToDelete =
            systemMetadataService.findByRunIdAfter(
                opContext,
                runId,
                hardDelete,
                aspectRowsToDelete.get(aspectRowsToDelete.size() - 1),
                systemMetadataServiceConfig.getLimit().getResults().getApiDefault());
        log.info("{} remaining rows to delete...", stringifyRowCount(aspectRowsToDelete.size()));
        log.info("deleting...");
        rollbackRunResult =
            entityService.rollbackRun(opContext, aspectRowsToDelete, runId, hardDelete);
        deletedRows.addAll(rollbackRunResult.getRowsRolledBack());
        unknownToRegistryByUrn(opContext, aspectRowsToDelete)
            .forEach((urn, rows) -> unknownByUrn.merge(urn, rows, Long::sum));
        rowsDeletedFromEntityDeletion += rollbackRunResult.getRowsDeletedFromEntityDeletion();
        addDroppedSideEffects(droppedSideEffects, rollbackRunResult);
        aspectRowsToDelete.stream()
            .filter(row -> row.isKeyAspect() && !isUnknownToRegistry(opContext, row))
            .forEach(allKeyAspects::add);
        recordRollbackPage(metrics, rollbackRunResult);
      }

      entityService.applyDroppedRollbackSideEffects(opContext, runId, droppedSideEffects);

      // Rollback timeseries aspects
      DeleteAspectValuesResult timeseriesRollbackResult =
          timeseriesAspectService.rollbackTimeseriesAspects(opContext, runId);
      int timeseriesDeleted = timeseriesRollbackResult.getNumDocsDeleted().intValue();
      rowsDeletedFromEntityDeletion += timeseriesDeleted;
      if (timeseriesDeleted > 0) {
        metrics.recordRows(timeseriesDeleted);
        metrics.recordPage();
      }

      log.info("finished deleting {} rows", deletedRows.size());
      // Execute path: aspectsReverted counts what rollbackRun actually reverted. Master did not
      // subtract key aspects here (soft delete already excludes them from rowsRolledBack), and
      // subtracting again would double-count to 0. Dry-run keeps the subtract below.
      int aspectsReverted = deletedRows.size() + rowsDeletedFromEntityDeletion;

      // A hard rollback can keep an entity others wrote to, so count the keys it removed. A soft
      // rollback marks every key row's entity removed without rolling the key row back.
      final long entitiesDeleted =
          hardDelete
              ? deletedRows.stream().filter(AspectRowSummary::isKeyAspect).count()
              : allKeyAspects.size();
      final long affectedEntities =
          deletedRows.stream()
              .collect(Collectors.groupingBy(AspectRowSummary::getUrn))
              .keySet()
              .size();
      final long aspectsLeftInPlace =
          leftInPlace(
              unknownByUrn,
              hardDelete
                  ? deletedRows.stream()
                      .filter(AspectRowSummary::isKeyAspect)
                      .map(AspectRowSummary::getUrn)
                      .collect(Collectors.toSet())
                  : Set.of());

      final AspectRowSummaryArray rowSummaries =
          new AspectRowSummaryArray(
              aspectRowsToDelete.subList(0, Math.min(100, aspectRowsToDelete.size())));

      log.info("computing aspects affected by this rollback...");
      // Compute the aspects that exist referencing the key aspects we are deleting, across all
      // pages visited. A hard rollback deletes an entity only when no other run wrote to it, so
      // only the entities it kept can have other runs' aspects; one lookup per deleted key would
      // only slow down a large run. A soft rollback hides every key row's entity, so all count.
      final Set<String> rolledBackKeys =
          deletedRows.stream()
              .filter(AspectRowSummary::isKeyAspect)
              .map(AspectRowSummary::getUrn)
              .collect(Collectors.toSet());
      final List<AspectRowSummary> affectedAspectsList =
          allKeyAspects.stream()
              .filter(key -> !hardDelete || !rolledBackKeys.contains(key.getUrn()))
              .map(
                  (AspectRowSummary urn) ->
                      systemMetadataService.findByUrn(
                          opContext,
                          urn.getUrn(),
                          false,
                          0,
                          systemMetadataServiceConfig.getLimit().getResults().getApiDefault()))
              .flatMap(List::stream)
              .filter(
                  row ->
                      !row.getRunId().equals(runId)
                          && !row.isKeyAspect()
                          && !row.getAspectName().equals(Constants.STATUS_ASPECT_NAME))
              .collect(Collectors.toList());

      long affectedAspects = affectedAspectsList.size();
      long unsafeEntitiesCount =
          affectedAspectsList.stream()
              .collect(Collectors.groupingBy(AspectRowSummary::getUrn))
              .keySet()
              .size();

      final List<UnsafeEntityInfo> unsafeEntityInfos =
          affectedAspectsList.stream()
              .map(AspectRowSummary::getUrn)
              .distinct()
              .map(
                  urn -> {
                    UnsafeEntityInfo unsafeEntityInfo = new UnsafeEntityInfo();
                    unsafeEntityInfo.setUrn(urn);
                    return unsafeEntityInfo;
                  })
              // Return at most 1 million rows
              .limit(DEFAULT_UNSAFE_ENTITIES_PAGE_SIZE)
              .collect(Collectors.toList());

      log.info("calculation done.");

      if (aspectsLeftInPlace > 0) {
        log.warn(
            "Rollback of run {} left {} rows in place: this version doesn't know their entity type"
                + " or aspect",
            runId,
            aspectsLeftInPlace);
      }

      updateExecutionRequestStatus(opContext, runId, ROLLED_BACK_STATUS);

      return withAspectsLeftInPlace(
          new RollbackResponse()
              .setAspectsAffected(affectedAspects)
              .setAspectsReverted(aspectsReverted)
              .setEntitiesAffected(affectedEntities)
              .setEntitiesDeleted(entitiesDeleted)
              .setUnsafeEntitiesCount(unsafeEntitiesCount)
              .setUnsafeEntities(new UnsafeEntityInfoArray(unsafeEntityInfos))
              .setAspectRowSummaries(rowSummaries),
          aspectsLeftInPlace);
    } catch (AuthenticationException e) {
      metrics.failed("unauthorized");
      throw e;
    } catch (Throwable e) {
      metrics.failed("unexpected");
      throw e;
    } finally {
      metrics.finish();
    }
  }

  private static void addDroppedSideEffects(
      @Nonnull List<MCPItem> droppedSideEffects, @Nonnull RollbackRunResult page) {
    if (page.getDroppedSideEffects() != null) {
      droppedSideEffects.addAll(page.getDroppedSideEffects());
    }
  }

  private static void recordRollbackPage(
      final LongRunningOperationMetrics metrics, final RollbackRunResult result) {
    int processed = result.getRowsRolledBack().size() + result.getRowsDeletedFromEntityDeletion();
    // Always count the page — it completed regardless of whether rows were deleted. Volume is
    // conditional so a zero-row page does not inflate entities_processed / rows_processed.
    metrics.recordPage();
    if (processed > 0) {
      metrics.recordRows(processed);
    }
  }

  public void updateExecutionRequestStatus(
      @Nonnull OperationContext opContext, @Nonnull String runId, @Nonnull String status) {
    try {
      final Urn executionRequestUrn =
          EntityKeyUtils.convertEntityKeyToUrn(
              new ExecutionRequestKey().setId(runId), Constants.EXECUTION_REQUEST_ENTITY_NAME);
      EnvelopedAspect aspect =
          entityService.getLatestEnvelopedAspect(
              opContext,
              executionRequestUrn.getEntityType(),
              executionRequestUrn,
              Constants.EXECUTION_REQUEST_RESULT_ASPECT_NAME);
      if (aspect == null) {
        log.warn("Aspect for execution request with runId {} not found", runId);
      } else {
        final MetadataChangeProposal proposal = new MetadataChangeProposal();
        ExecutionRequestResult requestResult = new ExecutionRequestResult(aspect.getValue().data());
        requestResult.setStatus(status);
        proposal.setEntityUrn(executionRequestUrn);
        proposal.setEntityType(Constants.EXECUTION_REQUEST_ENTITY_NAME);
        proposal.setAspectName(Constants.EXECUTION_REQUEST_RESULT_ASPECT_NAME);
        proposal.setAspect(GenericRecordUtils.serializeAspect(requestResult));
        proposal.setChangeType(ChangeType.UPSERT);

        // The caller's stamp: the user who asked for the rollback (the session, or an audit actor
        // set by a trusted caller), or the system when the system runs it.
        entityService.ingestProposal(opContext, proposal, opContext.getAuditStamp(), false);
      }
    } catch (Exception e) {
      log.error(
          String.format(
              "Not able to update execution result aspect with runId %s and new status %s.",
              runId, status),
          e);
    }
  }

  private boolean isAuthorized(
      @Nonnull OperationContext opContext, @Nonnull List<AspectRowSummary> rowSummaries) {

    return AuthUtil.isAPIAuthorizedEntityUrns(
        opContext,
        DELETE,
        rowSummaries.stream()
            .map(AspectRowSummary::getUrn)
            .map(UrnUtils::getUrn)
            .collect(Collectors.toSet()));
  }

  /** Rows of entity types or aspects this registry doesn't know, counted per urn. */
  @Nonnull
  private static Map<String, Long> unknownToRegistryByUrn(
      @Nonnull OperationContext opContext, @Nonnull List<AspectRowSummary> rows) {
    return rows.stream()
        .filter(row -> isUnknownToRegistry(opContext, row))
        .collect(Collectors.groupingBy(AspectRowSummary::getUrn, Collectors.counting()));
  }

  /**
   * The unknown rows a rollback leaves. Deleting an entity removes every row of it, those of
   * aspects this registry doesn't know included, so the rows of {@code deletedUrns} aren't left.
   */
  private static long leftInPlace(
      @Nonnull Map<String, Long> unknownByUrn, @Nonnull Set<String> deletedUrns) {
    return unknownByUrn.entrySet().stream()
        .filter(entry -> !deletedUrns.contains(entry.getKey()))
        .mapToLong(Map.Entry::getValue)
        .sum();
  }

  /** Set only when rows were left, so a response without any is unchanged. */
  @Nonnull
  private static RollbackResponse withAspectsLeftInPlace(
      @Nonnull RollbackResponse response, final long aspectsLeftInPlace) {
    return aspectsLeftInPlace > 0 ? response.setAspectsLeftInPlace(aspectsLeftInPlace) : response;
  }

  private static boolean isUnknownToRegistry(
      @Nonnull OperationContext opContext, @Nonnull AspectRowSummary row) {
    return handling()
        .isUnknownUrn(opContext.getEntityRegistry(), row.getUrn(), row.getAspectName());
  }

  private String stringifyRowCount(int size) {
    if (size < systemMetadataServiceConfig.getLimit().getResults().getMax()) {
      return String.valueOf(size);
    } else {
      return "at least " + size;
    }
  }

  /** Nothing was rolled back in this process: the rollback was handed off. */
  @Nonnull
  private static RollbackResponse handedOff() {
    return new RollbackResponse()
        .setAspectRowSummaries(new AspectRowSummaryArray())
        .setEntitiesAffected(0)
        .setAspectsAffected(0)
        .setEntitiesDeleted(0)
        .setAspectsReverted(0)
        .setUnsafeEntitiesCount(0)
        .setUnsafeEntities(new UnsafeEntityInfoArray());
  }

  /** Spaces out the pages; an interrupt (the job was cancelled) stops the rollback. */
  void pauseBetweenPages() {
    try {
      TimeUnit.SECONDS.sleep(ELASTIC_BATCH_DELETE_SLEEP_SEC);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Rollback was interrupted between pages", e);
    }
  }
}
