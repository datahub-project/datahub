package com.linkedin.datahub.upgrade.system;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.ReadItem;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityUtils;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.Nullable;

/**
 * Generic upgrade step class for generating MCPs for a given aspect in order to update SQL+ES
 * documents
 */
@Slf4j
public abstract class AbstractMCPStep implements UpgradeStep {
  public static final String LAST_URN_KEY = "lastUrn";

  private final OperationContext opContext;
  private final EntityService<?> entityService;
  private final AspectDao aspectDao;

  private final int batchSize;
  private final int batchDelayMs;
  private final int limit;

  public AbstractMCPStep(
      OperationContext opContext,
      EntityService<?> entityService,
      AspectDao aspectDao,
      Integer batchSize,
      Integer batchDelayMs,
      Integer limit) {
    this.opContext = opContext;
    this.entityService = entityService;
    this.aspectDao = aspectDao;
    this.batchSize = batchSize;
    this.batchDelayMs = batchDelayMs;
    this.limit = limit;
    log.info("{} initialized", id());
  }

  @Nonnull
  protected abstract List<String> getAspectNames();

  protected Urn getUpgradeIdUrn() {
    return BootstrapStep.getUpgradeUrn(id());
  }

  /** Optionally apply an urn-like sql filter, otherwise all urns */
  @VisibleForTesting
  @Nullable
  public abstract String getUrnLike();

  /**
   * Whether to continue processing subsequent batches when validation fails for a batch.
   *
   * <p>Override to return {@code true} in subclasses that need to continue processing even when
   * some batches fail validation. This is useful for upgrade steps that process legacy data which
   * may have validation issues that cannot be fixed by mutation hooks.
   *
   * <p>When {@code true}, validation failures are logged as errors but processing continues.
   *
   * @return {@code false} by default (fail fast on validation errors)
   */
  @VisibleForTesting
  public boolean continueOnValidationFailure() {
    return false;
  }

  /**
   * Whether version snapshot rows are left out of this step. Content writers skip them (snapshots
   * are immutable copies; a content rewrite would be rejected by the write validator and fail the
   * whole step). Override to return {@code false} only for schema-shape migrations that must keep
   * snapshots in line with HEAD.
   */
  protected boolean skipSnapshots() {
    return true;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    log.info("Starting {}", id());
    return (context) -> {
      // Resume state
      Optional<DataHubUpgradeResult> prevResult =
          context.upgrade().getUpgradeResult(opContext, getUpgradeIdUrn(), entityService);
      String resumeUrn =
          prevResult
              .filter(
                  result ->
                      DataHubUpgradeState.IN_PROGRESS.equals(result.getState())
                          && result.getResult() != null
                          && result.getResult().containsKey(LAST_URN_KEY))
              .map(result -> result.getResult().get(LAST_URN_KEY))
              .orElse(null);
      if (resumeUrn != null) {
        log.info("{}: Resuming from URN: {}", getUpgradeIdUrn(), resumeUrn);
      }

      // re-using for configuring the sql scan
      RestoreIndicesArgs argsBuilder =
          new RestoreIndicesArgs()
              .aspectNames(getAspectNames())
              .batchSize(batchSize)
              .lastUrn(resumeUrn)
              .urnBasedPagination(resumeUrn != null)
              .limit(limit);

      if (getUrnLike() != null) {
        argsBuilder = argsBuilder.urnLike(getUrnLike());
      }
      // Bind to a final local so the streaming consumer lambda can capture it.
      final RestoreIndicesArgs args = argsBuilder;

      aspectDao.streamAspectBatches(
          opContext,
          args,
          stream -> {
            stream
                .partition(args.batchSize)
                .forEach(
                    batch -> {
                      log.info(
                          "Processing batch({}) of size {}.",
                          String.join(",", getAspectNames()),
                          batchSize);

                      // Collect batch items first so we can track progress even on failure
                      List<ChangeItemImpl> batchItems =
                          (skipSnapshots()
                                  ? SnapshotRows.withoutSnapshots(
                                      opContext, batch.collect(Collectors.toList()))
                                  : batch.collect(Collectors.toList()))
                              .stream()
                                  .<SystemAspect>flatMap(
                                      ebeanAspectV2 ->
                                          EntityUtils.toSystemAspectFromEbeanAspects(
                                              opContext,
                                              opContext.getRetrieverContext(),
                                              Set.of(ebeanAspectV2))
                                              .stream())
                                  .map(
                                      systemAspect ->
                                          ChangeItemImpl.builder()
                                              .changeType(ChangeType.UPSERT)
                                              .urn(systemAspect.getUrn())
                                              .entitySpec(systemAspect.getEntitySpec())
                                              .aspectName(systemAspect.getAspectName())
                                              .aspectSpec(systemAspect.getAspectSpec())
                                              .recordTemplate(systemAspect.getRecordTemplate())
                                              .auditStamp(systemAspect.getAuditStamp())
                                              .systemMetadata(
                                                  withAppSource(systemAspect.getSystemMetadata()))
                                              .build(opContext.getAspectRetriever()))
                                  .collect(Collectors.toList());

                      // Track last URN for progress regardless of validation outcome
                      Urn lastUrn =
                          batchItems.stream()
                              .reduce((a, b) -> b)
                              .map(ReadItem::getUrn)
                              .orElse(null);

                      // Filter out invalid items if configured to continue on validation failure
                      List<ChangeItemImpl> validItems = batchItems;
                      if (continueOnValidationFailure()) {
                        ValidationExceptionCollection exceptions =
                            AspectsBatch.validateProposed(
                                opContext, batchItems, opContext.getRetrieverContext(), opContext);
                        if (!exceptions.isEmpty()) {
                          validItems = new ArrayList<>(exceptions.successful(batchItems));
                          log.error(
                              "{}: Validation failed for {} items, continuing with {} valid items. Errors: {}",
                              id(),
                              batchItems.size() - validItems.size(),
                              validItems.size(),
                              exceptions);
                        }
                      }

                      if (!validItems.isEmpty()) {
                        AspectsBatch aspectsBatch =
                            AspectsBatchImpl.builder()
                                .retrieverContext(opContext.getRetrieverContext())
                                .items(validItems)
                                .build(opContext);

                        // re-ingest the aspects to trigger side effects
                        entityService.ingestProposal(opContext, aspectsBatch, true);
                      }

                      // record progress
                      if (lastUrn != null) {
                        log.info("{}: Saving state. Last urn:{}", getUpgradeIdUrn(), lastUrn);
                        context
                            .upgrade()
                            .setUpgradeResult(
                                opContext,
                                getUpgradeIdUrn(),
                                entityService,
                                DataHubUpgradeState.IN_PROGRESS,
                                Map.of(LAST_URN_KEY, lastUrn.toString()));
                      }

                      if (batchDelayMs > 0) {
                        log.info("Sleeping for {} ms", batchDelayMs);
                        try {
                          Thread.sleep(batchDelayMs);
                        } catch (InterruptedException e) {
                          throw new RuntimeException(e);
                        }
                      }
                    });
            return null;
          });

      BootstrapStep.setUpgradeResult(opContext, getUpgradeIdUrn(), entityService);
      context.report().addLine("State updated: " + getUpgradeIdUrn());

      return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
    };
  }

  @Override
  /** Returns whether the upgrade should be skipped. */
  public boolean skip(UpgradeContext context) {
    Optional<DataHubUpgradeResult> prevResult =
        context.upgrade().getUpgradeResult(opContext, getUpgradeIdUrn(), entityService);

    boolean previousRunFinal =
        prevResult
            .filter(
                result ->
                    DataHubUpgradeState.SUCCEEDED.equals(result.getState())
                        || DataHubUpgradeState.ABORTED.equals(result.getState()))
            .isPresent();

    if (previousRunFinal) {
      log.info(
          "{} was already run. State: {} Skipping.",
          id(),
          prevResult.map(DataHubUpgradeResult::getState));
    }
    return previousRunFinal;
  }

  private static SystemMetadata withAppSource(@Nullable SystemMetadata systemMetadata) {
    return SystemUpdateMetadata.fromStored(systemMetadata);
  }
}
