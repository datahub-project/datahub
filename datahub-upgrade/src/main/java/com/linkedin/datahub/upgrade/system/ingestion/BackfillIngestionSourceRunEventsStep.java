package com.linkedin.datahub.upgrade.system.ingestion;

import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_RESULT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.EXECUTION_REQUEST_ENTITY_NAME;
import static com.linkedin.metadata.Constants.EXECUTION_REQUEST_INPUT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.EXECUTION_REQUEST_RESULT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INGESTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_RUN_EVENT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_RUN_SUMMARY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;

import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.execution.ExecutionRequestInput;
import com.linkedin.execution.ExecutionRequestResult;
import com.linkedin.ingestion.DataHubIngestionSourceInfo;
import com.linkedin.ingestion.DataHubIngestionSourceRunSummary;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.entity.AspectUtils;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.ingestion.IngestionSourceRunEvents;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.LatestIngestionRuns;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Writes each existing ingestion source's {@code dataHubIngestionSourceRunSummary} from its latest,
 * latest successful and latest failed runs, and a {@code dataHubIngestionSourceRunEvent} for each
 * of those runs. Runs started after the upgrade are recorded by {@code
 * IngestionSourceRunEventHook}. The summary is merged with any the hook has written since (see
 * {@code IngestionSourceRunSummaryMutator}), so the backfill never moves it backwards.
 */
@Slf4j
public class BackfillIngestionSourceRunEventsStep implements UpgradeStep {

  private static final String UPGRADE_ID = "BackfillIngestionSourceRunEventsStep_V1";
  private static final Urn UPGRADE_ID_URN = BootstrapStep.getUpgradeUrn(UPGRADE_ID);
  // Sources are written as the scroll walks them, so the cursor must not depend on score.
  private static final List<SortCriterion> SCROLL_SORT =
      List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING));

  private final OperationContext opContext;
  private final EntityService<?> entityService;
  private final SearchService searchService;
  private final EntitySearchService entitySearchService;
  private final boolean reprocessEnabled;
  private final Integer batchSize;

  public BackfillIngestionSourceRunEventsStep(
      OperationContext opContext,
      EntityService<?> entityService,
      SearchService searchService,
      EntitySearchService entitySearchService,
      boolean reprocessEnabled,
      Integer batchSize) {
    this.opContext = opContext;
    this.entityService = entityService;
    this.searchService = searchService;
    this.entitySearchService = entitySearchService;
    this.reprocessEnabled = reprocessEnabled;
    this.batchSize = batchSize;
  }

  @Override
  public String id() {
    return UPGRADE_ID;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return (context) -> {
      AuditStamp auditStamp =
          new AuditStamp()
              .setActor(UrnUtils.getUrn(SYSTEM_ACTOR))
              .setTime(System.currentTimeMillis());
      Set<Urn> failedSources = new HashSet<>();
      String scrollId = null;
      do {
        scrollId = backfillBatch(auditStamp, scrollId, failedSources);
      } while (scrollId != null);

      // Without the marker the next system update retries; rewriting is a no-op.
      if (!failedSources.isEmpty()) {
        log.error(
            "{} failed for {} ingestion source(s): {}", id(), failedSources.size(), failedSources);
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }
      BootstrapStep.setUpgradeResult(context.opContext(), UPGRADE_ID_URN, entityService);
      return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
    };
  }

  @Override
  public boolean isOptional() {
    return true;
  }

  @Override
  public boolean skip(UpgradeContext context) {
    if (reprocessEnabled) {
      return false;
    }
    boolean previouslyRun =
        entityService.exists(
            context.opContext(), UPGRADE_ID_URN, DATA_HUB_UPGRADE_RESULT_ASPECT_NAME, true);
    if (previouslyRun) {
      log.info("{} was already run. Skipping.", id());
    }
    return previouslyRun;
  }

  @Nullable
  private String backfillBatch(
      @Nonnull AuditStamp auditStamp, @Nullable String scrollId, @Nonnull Set<Urn> failedSources) {
    ScrollResult page =
        searchService.scrollAcrossEntities(
            opContext.withSearchFlags(
                flags ->
                    flags
                        .setFulltext(true)
                        .setSkipCache(true)
                        .setSkipHighlighting(true)
                        .setSkipAggregates(true)),
            List.of(INGESTION_SOURCE_ENTITY_NAME),
            "*",
            // Every source, including ones the hook already wrote a summary for: that summary may
            // hold only the runs seen since deploy, and the summary merge keeps it correct.
            null,
            SCROLL_SORT,
            scrollId,
            null,
            batchSize);
    if (page.getEntities().isEmpty()) {
      return null;
    }
    Set<Urn> sourceUrns =
        page.getEntities().stream().map(SearchEntity::getEntity).collect(Collectors.toSet());
    try {
      List<MetadataChangeProposal> proposals =
          proposals(entitySearchService.getLatestIngestionRuns(opContext, sourceUrns));
      // As in the hook, summaries and events are separate writes, summaries first: a batch mixing
      // a versioned and a timeseries aspect is not one transaction, and the summary is what the
      // source list reads.
      ingest(auditStamp, aspects(proposals, INGESTION_SOURCE_RUN_SUMMARY_ASPECT_NAME));
      ingest(auditStamp, aspects(proposals, INGESTION_SOURCE_RUN_EVENT_ASPECT_NAME));
    } catch (RuntimeException e) {
      log.warn("Failed to backfill run summaries for ingestion sources {}", sourceUrns, e);
      failedSources.addAll(sourceUrns);
    }
    return page.getScrollId();
  }

  @Nonnull
  private static List<MetadataChangeProposal> aspects(
      @Nonnull List<MetadataChangeProposal> proposals, @Nonnull String aspectName) {
    return proposals.stream()
        .filter(proposal -> aspectName.equals(proposal.getAspectName()))
        .collect(Collectors.toList());
  }

  private void ingest(
      @Nonnull AuditStamp auditStamp, @Nonnull List<MetadataChangeProposal> proposals) {
    if (proposals.isEmpty()) {
      return;
    }
    // The proposals are for unrelated sources, so one rejected proposal (e.g. for a source
    // deleted since it was read) must not cost the rest of the page.
    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(proposals, auditStamp, opContext.getRetrieverContext())
            .buildSkippingRejected(opContext);
    for (Pair<MetadataChangeProposal, Exception> rejected : batch.getRejectedProposals()) {
      log.warn(
          "Skipped a {} for ingestion source {}",
          rejected.getFirst().getAspectName(),
          rejected.getFirst().getEntityUrn(),
          rejected.getSecond());
    }
    entityService.ingestProposal(opContext, batch, false);
  }

  @Nonnull
  private List<MetadataChangeProposal> proposals(
      @Nonnull Map<Urn, LatestIngestionRuns> runsBySource) {
    if (runsBySource.isEmpty()) {
      return List.of();
    }
    Map<Urn, EntityResponse> runs =
        entityResponses(
            EXECUTION_REQUEST_ENTITY_NAME,
            runsBySource.values().stream().flatMap(this::runUrns).collect(Collectors.toSet()),
            Set.of(EXECUTION_REQUEST_INPUT_ASPECT_NAME, EXECUTION_REQUEST_RESULT_ASPECT_NAME));
    Map<Urn, EntityResponse> sources =
        entityResponses(
            INGESTION_SOURCE_ENTITY_NAME,
            runsBySource.keySet(),
            Set.of(INGESTION_INFO_ASPECT_NAME));

    List<MetadataChangeProposal> proposals = new ArrayList<>();
    runsBySource.forEach(
        (sourceUrn, latestRuns) -> {
          // Search can still return a source that was deleted; writing would recreate it.
          DataHubIngestionSourceInfo source =
              aspect(
                  sources.get(sourceUrn),
                  INGESTION_INFO_ASPECT_NAME,
                  DataHubIngestionSourceInfo.class);
          ExecutionRequestInput latestInput = input(runs, latestRuns.getLatestRun());
          if (source == null || latestInput == null) {
            return;
          }
          runUrns(latestRuns)
              .filter(runUrn -> input(runs, runUrn) != null)
              .forEach(
                  runUrn ->
                      proposals.add(
                          AspectUtils.buildMetadataChangeProposal(
                              sourceUrn,
                              INGESTION_SOURCE_RUN_EVENT_ASPECT_NAME,
                              IngestionSourceRunEvents.buildEvent(
                                  runUrn,
                                  input(runs, runUrn),
                                  result(runs, runUrn),
                                  source.getType()))));

          DataHubIngestionSourceRunSummary summary =
              IngestionSourceRunEvents.buildSummary(
                  latestRuns.getLatestRun(), latestInput, result(runs, latestRuns.getLatestRun()));
          ExecutionRequestInput success = input(runs, latestRuns.getLatestSuccessfulRun());
          if (success != null) {
            IngestionSourceRunEvents.setLastSuccess(
                summary, latestRuns.getLatestSuccessfulRun(), success.getRequestedAt());
          }
          ExecutionRequestInput failure = input(runs, latestRuns.getLatestFailedRun());
          if (failure != null) {
            summary.setLastFailedRunRequestedAtMillis(failure.getRequestedAt());
          }
          proposals.add(
              AspectUtils.buildMetadataChangeProposal(
                  sourceUrn, INGESTION_SOURCE_RUN_SUMMARY_ASPECT_NAME, summary));
        });
    return proposals;
  }

  @Nonnull
  private Stream<Urn> runUrns(@Nonnull LatestIngestionRuns latestRuns) {
    return Stream.of(
            latestRuns.getLatestFailedRun(),
            latestRuns.getLatestSuccessfulRun(),
            latestRuns.getLatestRun())
        .filter(Objects::nonNull)
        .distinct();
  }

  @Nullable
  private static ExecutionRequestInput input(
      @Nonnull Map<Urn, EntityResponse> runs, @Nullable Urn runUrn) {
    return runUrn != null
        ? aspect(runs.get(runUrn), EXECUTION_REQUEST_INPUT_ASPECT_NAME, ExecutionRequestInput.class)
        : null;
  }

  @Nullable
  private static ExecutionRequestResult result(
      @Nonnull Map<Urn, EntityResponse> runs, @Nonnull Urn runUrn) {
    return aspect(
        runs.get(runUrn), EXECUTION_REQUEST_RESULT_ASPECT_NAME, ExecutionRequestResult.class);
  }

  @Nonnull
  private Map<Urn, EntityResponse> entityResponses(
      @Nonnull String entityName, @Nonnull Set<Urn> urns, @Nonnull Set<String> aspectNames) {
    try {
      return entityService.getEntitiesV2(opContext, entityName, urns, aspectNames);
    } catch (URISyntaxException e) {
      throw new IllegalStateException("Invalid urn reading " + entityName + " " + urns, e);
    }
  }

  @Nullable
  private static <T extends RecordTemplate> T aspect(
      @Nullable EntityResponse response, @Nonnull String aspectName, @Nonnull Class<T> clazz) {
    EnvelopedAspect aspect = response != null ? response.getAspects().get(aspectName) : null;
    return aspect != null ? RecordUtils.toRecordTemplate(clazz, aspect.getValue().data()) : null;
  }
}
