package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.models.graph.RelatedEntity;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.run.DeleteEntityResponse;
import com.linkedin.metadata.run.DeleteReferencesResponse;
import com.linkedin.metadata.run.RelatedAspectArray;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.service.HardDeleteDispatcher;
import com.linkedin.metadata.service.HardDeleteRequest;
import com.linkedin.metadata.service.async.delete.ReliableHardDelete;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.timeseries.DeleteAspectValuesResult;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * The hard deletes the entity client, the Rest.li entity resource and the OpenAPI entity deletes
 * run, in one place. The caller has already authorized each one.
 *
 * <p>Each delete is offered once to the {@link HardDeleteDispatcher}, when there is one, with the
 * aspect versions the entity has when the delete is requested. When the dispatcher takes it (it
 * hands the delete to another process, or runs it itself), nothing more is deleted here and the
 * method returns zero counts, except the two Rest.li-only methods: they count before the offer
 * (only when there is a dispatcher), report those counts, and set {@code queued} only when the
 * delete was queued rather than already done ({@link HardDeleteDispatcher#offer}). When it
 * declines, or there is none, today's code runs here, unchanged: {@code
 * featureFlags.reliableHardDelete} ({@link ReliableHardDelete#isEnabled()}) picks the delete
 * bounded by the versions or today's unbounded {@code deleteUrn}. An entity that does not exist is
 * not offered; today's code handles it.
 *
 * <p>With {@code hardDelete.delete-columns-enabled} on, and always for a version snapshot, a
 * dataset's column entities are deleted right before the dataset itself ({@link #deleteColumnsOf}).
 * An ingestion rollback does not come through here, so it leaves them in place.
 */
@Slf4j
public class HardDeleteService {
  /**
   * What {@link #deleteColumnsOf} did.
   *
   * @param deleted how many columns were deleted, counting any that were already gone
   * @param versions what the delete of the dataset itself must be bounded by: as captured, without
   *     the schema when the columns were kept, because only the schema names them
   */
  public record ColumnDelete(int deleted, @Nonnull Optional<DeleteCeiling> versions) {}

  /**
   * The references still to remove after {@link #deleteReferencesThenEntity(OperationContext, Urn,
   * Function)} has deleted the entity, or decided not to. {@link #choice()} is known then. {@link
   * Choice#PENDING} is an entity that was already gone. {@link HardDeleteService#HANDED_OFF} is
   * {@link Choice#HANDED_OFF}: nothing was deleted here and nothing is left to run.
   */
  public static final class ReferenceCleanup implements Runnable {
    /** What an in-process entity-and-references delete did about the referrers. */
    public enum Choice {
      /**
       * The entity was already gone. {@link #run()} only cleans its references, or does nothing
       * when those were taken elsewhere.
       */
      PENDING,
      /**
       * Incoming graph edges were at most the limit: they were removed, then the entity. {@link
       * #run()} removes the references that are not graph edges.
       */
      REFERENCES_THEN_ENTITY,
      /**
       * Incoming graph edges were over the limit and the over-limit mode is {@link
       * GraphReferenceOverLimit#SKIP}: only the entity was hard-deleted, and the key delete dropped
       * its graph edges, so the entities that held them keep the URN in their aspects. {@link
       * #run()} still removes the references that are not graph edges.
       */
      ENTITY_ONLY,
      /** The delete was taken by another process, which also cleans the references. */
      HANDED_OFF
    }

    private final Choice choice;
    private final Runnable body;

    private ReferenceCleanup(final Choice choice, final Runnable body) {
      this.choice = choice;
      this.body = body;
    }

    /** An absent entity. {@link #choice()} stays {@link Choice#PENDING}. */
    static ReferenceCleanup pending(final Runnable work) {
      return new ReferenceCleanup(Choice.PENDING, work);
    }

    @Nonnull
    public Choice choice() {
      return choice;
    }

    @Override
    public void run() {
      body.run();
    }
  }

  /**
   * What {@link #deleteReferencesThenEntity(OperationContext, Urn, Function)} returns when the
   * entity delete was taken elsewhere: nothing was deleted here and nothing is left to run.
   */
  public static final ReferenceCleanup HANDED_OFF =
      new ReferenceCleanup(ReferenceCleanup.Choice.HANDED_OFF, () -> {});

  private static final String ES_FIELD_TIMESTAMP = "timestampMillis";

  static final String GRAPH_REFERENCES_SKIPPED_METRIC =
      "datahub.hard_delete.graph_references_skipped";

  static final String DEPENDENTS_SKIPPED_METRIC = "datahub.hard_delete.dependents_skipped";

  /** Referrers a skipped delete names in its warning, so a repair can start from them. */
  static final int SKIPPED_REFERRERS_LOGGED = 10;

  private final EntityService<?> entityService;
  private final DeleteEntityService deleteEntityService;
  private final TimeseriesAspectService timeseriesAspectService;
  private final ReliableHardDelete reliableHardDelete;
  @Nullable private final HardDeleteDispatcher dispatcher;
  private final int graphReferenceCleanupLimit;
  private final GraphReferenceOverLimit overLimit;
  private final Supplier<List<DependentEntityCleanup>> dependentCleanups;

  /**
   * @param dispatcher null runs every delete here
   * @param graphReferenceCleanupLimit most incoming graph edges removed before the entity when the
   *     delete runs here. Above it, {@code overLimit} decides. Every edge is over a limit of 0.
   *     Negative is rejected.
   * @param overLimit what {@link #deleteReferencesThenEntity} does above the limit: {@link
   *     GraphReferenceOverLimit#SKIP} deletes the entity without the graph references, and {@link
   *     GraphReferenceOverLimit#REFUSE} removes nothing and fails the delete; it decides the same
   *     way when more entities depend on the entity than {@code
   *     hardDelete.dependents-in-request-limit}
   * @param dependentCleanups what else knows of the entities that depend on a deleted entity, and
   *     what goes before each is deleted; read at each delete, so a cleanup may itself use this
   *     service
   */
  public HardDeleteService(
      @Nonnull final EntityService<?> entityService,
      @Nonnull final DeleteEntityService deleteEntityService,
      @Nonnull final TimeseriesAspectService timeseriesAspectService,
      @Nonnull final ReliableHardDelete reliableHardDelete,
      @Nullable final HardDeleteDispatcher dispatcher,
      final int graphReferenceCleanupLimit,
      @Nonnull final GraphReferenceOverLimit overLimit,
      @Nonnull final Supplier<List<DependentEntityCleanup>> dependentCleanups) {
    this.entityService = Objects.requireNonNull(entityService, "entityService");
    this.deleteEntityService = Objects.requireNonNull(deleteEntityService, "deleteEntityService");
    this.timeseriesAspectService =
        Objects.requireNonNull(timeseriesAspectService, "timeseriesAspectService");
    this.reliableHardDelete = Objects.requireNonNull(reliableHardDelete, "reliableHardDelete");
    this.dispatcher = dispatcher;
    if (graphReferenceCleanupLimit < 0) {
      throw new IllegalArgumentException(
          "graph-reference-cleanup-limit must be at least 0, was " + graphReferenceCleanupLimit);
    }
    this.graphReferenceCleanupLimit = graphReferenceCleanupLimit;
    this.overLimit = Objects.requireNonNull(overLimit, "overLimit");
    this.dependentCleanups = Objects.requireNonNull(dependentCleanups, "dependentCleanups");
  }

  /**
   * Hard-deletes the entity, then the entities that depend on it ({@link #deleteDependents}).
   *
   * @return what {@code deleteUrn} returned; empty when the delete was taken elsewhere
   * @throws IllegalStateException when the bounded delete left the entity, as {@link
   *     ReliableHardDelete#delete(OperationContext, Urn)} does
   */
  @Nonnull
  public RollbackRunResult deleteEntity(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    return deleteEntities(opContext, List.of(urn)).get(0);
  }

  /**
   * Hard-deletes each entity, in order, as {@link #deleteEntity(OperationContext, Urn)} does. The
   * versions of all of them are captured before the first is deleted, so each bound is the state
   * when the request arrived. With more than one urn each delete is offered as one of many ({@link
   * HardDeleteDispatcher#dispatchOneOfMany}).
   *
   * @return one result per urn, in order
   */
  @Nonnull
  public List<RollbackRunResult> deleteEntities(
      @Nonnull final OperationContext opContext, @Nonnull final Collection<Urn> urns) {
    final Map<Urn, Optional<DeleteCeiling>> versions = new LinkedHashMap<>();
    urns.forEach(urn -> versions.put(urn, capture(opContext, urn)));
    final boolean oneOfMany = urns.size() > 1;
    return urns.stream()
        .map(
            urn -> {
              final Optional<DeleteCeiling> entityVersions = versions.get(urn);
              if (entityVersions.isPresent()
                  && offered(
                      opContext, HardDeleteRequest.entity(urn, entityVersions.get()), oneOfMany)) {
                return nothingDeletedHere();
              }
              final List<Urn> dependents = dependentsInRequest(opContext, urn);
              final ColumnDelete columns = deleteColumnsOf(opContext, urn, entityVersions);
              final RollbackRunResult deleted = deleteHere(opContext, urn, columns.versions());
              deleteDependents(opContext, urn, dependents);
              return deleted;
            })
        .collect(Collectors.toList());
  }

  /**
   * Removes the graph references other entities hold to the entity, then hard-deletes the entity,
   * and hands back the removal of the references that are not graph edges for the caller to run
   * where it runs that cleanup. The entity is deleted after its graph references: the key delete
   * drops the graph edges, so a later read would find none.
   *
   * <p>Nothing is removed until the delete validators and guards have accepted the key delete
   * ({@link EntityService#validateKeyDelete}), so a refused delete leaves the references in place.
   * The count of incoming graph edges, their removal and the entity delete then run under {@code
   * runHere}, so a transient failure is retried as the caller retries reference cleanup. At most
   * {@code graph-reference-cleanup-limit} edges are removed one by one before the entity is
   * deleted. Above the limit, with every edge over a limit of 0, the over-limit mode decides.
   * {@link GraphReferenceOverLimit#REFUSE} refuses the delete with a {@link
   * GraphReferenceLimitExceededException} before anything is removed. {@link
   * GraphReferenceOverLimit#SKIP} deletes the entity without removing the graph references ({@link
   * ReferenceCleanup.Choice#ENTITY_ONLY}), then logs a warning and counts {@code
   * datahub.hard_delete.graph_references_skipped}; a failed delete records nothing. The key delete
   * drops the graph edges, so the entities that held them keep the URN in their aspects. The count
   * is one {@code runHere} step and the cleanup and delete another, so a retry of the cleanup does
   * not count again, and the refusal is never retried. A failure of the validation, the count, the
   * page loop or the delete is thrown here and leaves the entity in place. When the entity does not
   * exist, only its references are offered, and the cleanup only cleans those, without a count.
   * Referrers that depend on the entity ({@code deleteWithDestination}) keep their reference and
   * are hard-deleted once the entity is gone, in a step of their own ({@link #deleteDependents}),
   * also when the entity was already gone; more of them than {@code
   * hardDelete.dependents-in-request-limit} follow the over-limit mode, decided before anything is
   * removed.
   *
   * @param runHere runs a step that stays in this process, the way the caller runs reference
   *     cleanup today
   * @return the references left to remove, whose {@code run} removes the ones that are not graph
   *     edges; {@link #HANDED_OFF} when the delete was queued elsewhere and has not run yet, a
   *     no-op {@link ReferenceCleanup.Choice#REFERENCES_THEN_ENTITY} when the dispatcher already
   *     ran it, and a no-op when only the references of an absent entity were taken
   * @throws GraphReferenceLimitExceededException when more graph edges point at the entity than the
   *     limit allows and the over-limit mode is {@link GraphReferenceOverLimit#REFUSE}
   */
  @Nonnull
  public ReferenceCleanup deleteReferencesThenEntity(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull
          final Function<Supplier<DeleteReferencesResponse>, DeleteReferencesResponse> runHere) {
    final Optional<DeleteCeiling> versions = capture(opContext, urn);
    if (versions.isPresent() && dispatcher != null) {
      final HardDeleteDispatcher.Outcome outcome =
          dispatcher
              .offer(opContext, HardDeleteRequest.entityAndReferences(urn, versions.get()))
              .outcome();
      if (outcome == HardDeleteDispatcher.Outcome.QUEUED) {
        return HANDED_OFF;
      }
      if (outcome == HardDeleteDispatcher.Outcome.DONE) {
        // The dispatcher deleted the entity and its references before it returned.
        return new ReferenceCleanup(ReferenceCleanup.Choice.REFERENCES_THEN_ENTITY, () -> {});
      }
    }
    // capture() is empty both when the entity is gone and when nothing needed the versions. Only
    // the first is an absent entity: with no dispatcher and the bounded delete off, the entity was
    // not read and is deleted unbounded below. The service cannot tell an absent entity from a live
    // one there, so stale edges to an absent entity above the limit are handled like any other.
    if (versions.isEmpty() && (dispatcher != null || reliableHardDelete.isEnabled())) {
      // Read, and over the limit decided, before the references are offered.
      final List<Urn> dependents = dependentsInRequest(opContext, urn);
      if (offered(opContext, HardDeleteRequest.references(urn))) {
        // The entity was already gone here; only its references were taken.
        deleteDependentsStep(opContext, urn, dependents, runHere);
        return ReferenceCleanup.pending(() -> {});
      }
      deleteDependentsStep(opContext, urn, dependents, runHere);
      return ReferenceCleanup.pending(
          () ->
              runHere.apply(
                  () -> deleteEntityService.deleteReferencesTo(opContext, urn, null, true)));
    }

    // A delete that validation refuses must not have removed a reference first.
    validateDelete(opContext, urn);

    // The count has its own retried step: the refusal below is deterministic, and retrying it would
    // only repeat the same count. It runs before anything is removed, because the key delete drops
    // the graph edges the count reads.
    final AtomicInteger referrers = new AtomicInteger();
    final AtomicReference<List<RelatedEntity>> skippedSample = new AtomicReference<>(List.of());
    // The entities deleted with this one, read with the count: the graph removal below skips them.
    final AtomicReference<List<Urn>> candidates = new AtomicReference<>(List.of());
    runHere.apply(
        () -> {
          referrers.set(deleteEntityService.countGraphReferrers(opContext, urn));
          if (referrers.get() > graphReferenceCleanupLimit
              && overLimit == GraphReferenceOverLimit.SKIP) {
            skippedSample.set(sampleSkippedReferrers(opContext, urn));
          }
          candidates.set(dependentCandidates(opContext, urn, overRequestLimit()));
          return noReferencesDeleted();
        });
    final boolean skipGraphReferences = referrers.get() > graphReferenceCleanupLimit;
    if (skipGraphReferences && overLimit == GraphReferenceOverLimit.REFUSE) {
      // Nothing has been removed yet. Walking this many referrers in one request is what the limit
      // prevents, and deleting the entity alone would leave them holding its URN.
      throw new GraphReferenceLimitExceededException(
          urn, referrers.get(), graphReferenceCleanupLimit);
    }
    final List<Urn> dependents = withinLimit(opContext, urn, candidates.get());
    runHere.apply(
        () -> {
          if (!skipGraphReferences) {
            deleteEntityService.deleteGraphReferences(opContext, urn);
          }
          final ColumnDelete columns = deleteColumnsOf(opContext, urn, versions);
          deleteHere(opContext, urn, columns.versions());
          return noReferencesDeleted();
        });
    if (skipGraphReferences) {
      // Recorded only once the entity is gone, so a delete that failed is not counted as skipped.
      recordSkippedGraphReferences(opContext, urn, referrers.get(), skippedSample.get());
    }
    // Its own step, after the entity is gone, so a retry of the step above does not repeat them. A
    // failure fails the request; a new one finds the entity gone and deletes what is left.
    deleteDependentsStep(opContext, urn, dependents, runHere);
    // The graph edges are gone with the entity (removed above, or dropped by the key delete): an
    // empty list leaves only the references that are not graph edges.
    return new ReferenceCleanup(
        skipGraphReferences
            ? ReferenceCleanup.Choice.ENTITY_ONLY
            : ReferenceCleanup.Choice.REFERENCES_THEN_ENTITY,
        () ->
            runHere.apply(
                () -> deleteEntityService.deleteReferencesTo(opContext, urn, List.of(), true)));
  }

  /**
   * The referrers a skipped delete names. It is only a diagnostic, read before the key delete drops
   * the edges, so a failure to read it must not fail a delete that is otherwise allowed.
   */
  @Nonnull
  private List<RelatedEntity> sampleSkippedReferrers(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    try {
      return deleteEntityService.sampleGraphReferrers(opContext, urn, SKIPPED_REFERRERS_LOGGED);
    } catch (RuntimeException e) {
      log.warn("Could not read a sample of the graph referrers of {}", urn, e);
      return List.of();
    }
  }

  private void recordSkippedGraphReferences(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      final int relationships,
      @Nonnull final List<RelatedEntity> sample) {
    // The key delete dropped the edges, so `datahub delete references` finds nothing until the
    // referring entities' edges are rebuilt: restore indices for them, then delete the references.
    log.warn(
        "Hard-deleted {} without removing the graph references to it: {} relationships point at"
            + " it, over the limit of {}. The entities that held them keep its URN in their"
            + " aspects. First referrers (urn, relationship type): {}. To repair, restore indices"
            + " for the referring entities (restore-indices with urn, or urnLike and aspectNames),"
            + " which rebuilds their graph edges, then run `datahub delete references --urn {}`.",
        urn,
        relationships,
        graphReferenceCleanupLimit,
        sample.stream()
            .map(entity -> entity.getUrn() + " " + entity.getRelationshipType())
            .collect(Collectors.joining(", ")),
        urn);
    opContext
        .getMetricUtils()
        .ifPresent(
            metricUtils ->
                metricUtils.incrementMicrometer(
                    GRAPH_REFERENCES_SKIPPED_METRIC, 1, "reason", "over_limit"));
  }

  /**
   * Runs the checks a hard delete of {@code urn} makes before it writes, so a caller that removes
   * something else first (references, timeseries values) does not remove it for a delete that is
   * then refused. See {@link EntityService#validateKeyDelete}.
   */
  public void validateDelete(@Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    entityService.validateKeyDelete(opContext, urn);
  }

  /**
   * Refuses the delete of {@code urn}, as {@link #deleteEntity} would when it runs here, when more
   * entities depend on it than {@code hardDelete.dependents-in-request-limit} and the over-limit
   * mode is {@link GraphReferenceOverLimit#REFUSE}: for a caller that writes something else before
   * it calls {@link #deleteEntity}, so a refused delete leaves that write undone. Reads nothing in
   * {@link GraphReferenceOverLimit#SKIP} mode, or when there is a dispatcher, which may take the
   * delete; a taken delete is not limited here.
   *
   * @throws GraphReferenceLimitExceededException when the delete would be refused
   */
  public void refuseIfDependentsOverLimit(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    if (overLimit == GraphReferenceOverLimit.REFUSE && dispatcher == null) {
      dependentsInRequest(opContext, urn);
    }
  }

  /**
   * Hard-deletes the entity, then its values of the timeseries aspects {@code timeseriesAspects} in
   * the window, as the Rest.li {@code delete} action does; the caller has already authorized both.
   *
   * @param timeseriesContext the context the timeseries values are deleted under when the delete
   *     stays in this process, as the Rest.li action deletes them today
   * @return the rows and timeseries documents deleted. When a dispatcher takes the delete, the
   *     counts are what existed just before it was offered ({@code -1} where a count failed), and
   *     {@code queued} is true only when it was queued rather than already done; the urn is left
   *     for the caller to set
   */
  @Nonnull
  public DeleteEntityResponse deleteEntityAndTimeseries(
      @Nonnull final OperationContext opContext,
      @Nonnull final OperationContext timeseriesContext,
      @Nonnull final Urn urn,
      @Nonnull final List<String> timeseriesAspects,
      @Nullable final Long startTimeMillis,
      @Nullable final Long endTimeMillis) {
    final Optional<DeleteCeiling> versions = capture(opContext, urn);
    if (versions.isPresent() && dispatcher != null) {
      // Counted before the offer: a delete the dispatcher runs itself is gone once it returns.
      final long rows =
          countOrUnknown(() -> entityService.countUrnRows(opContext, urn), "rows", urn);
      final long timeseriesRows =
          countOrUnknown(
              () ->
                  countTimeseries(
                      timeseriesContext, urn, timeseriesAspects, startTimeMillis, endTimeMillis),
              "timeseries rows",
              urn);
      final HardDeleteDispatcher.Outcome outcome =
          dispatcher
              .offer(
                  opContext,
                  HardDeleteRequest.entityAndTimeseries(
                      urn, versions.get(), timeseriesAspects, startTimeMillis, endTimeMillis))
              .outcome();
      if (outcome != HardDeleteDispatcher.Outcome.DECLINED) {
        final DeleteEntityResponse taken =
            new DeleteEntityResponse().setRows(rows).setTimeseriesRows(timeseriesRows);
        return outcome == HardDeleteDispatcher.Outcome.QUEUED ? taken.setQueued(true) : taken;
      }
    }

    final List<Urn> dependents = dependentsInRequest(opContext, urn);
    final ColumnDelete columns = deleteColumnsOf(opContext, urn, versions);
    final DeleteEntityResponse response = new DeleteEntityResponse();
    if (reliableHardDelete.isEnabled()) {
      response.setRows(reliableHardDelete.delete(opContext, urn, columns.versions()).rowsDeleted());
    } else {
      RollbackRunResult result = entityService.deleteUrn(opContext, urn);
      Integer rows = result.getRowsDeletedFromEntityDeletion();
      response.setRows(rows != null ? rows.longValue() : 0L);
    }
    final long numTimeseriesDocsDeleted =
        deleteTimeseriesAspects(
            timeseriesContext, urn, timeseriesAspects, startTimeMillis, endTimeMillis);
    log.info("Total number of timeseries aspect docs deleted: {}", numTimeseriesDocsDeleted);
    deleteDependents(opContext, urn, dependents);
    return response.setTimeseriesRows(numTimeseriesDocsDeleted);
  }

  /**
   * Deletes the references other entities hold to the entity, as today's cleanup does. When a
   * dispatcher takes the cleanup, the response is the dry run's count of what was there just before
   * it was offered ({@code total} -1 when the dry run failed), and {@code queued} is true only when
   * it was queued rather than already done.
   */
  @Nonnull
  public DeleteReferencesResponse deleteReferences(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    if (dispatcher == null) {
      return deleteEntityService.deleteReferencesTo(opContext, urn, false);
    }
    // Counted before the offer: a cleanup the dispatcher runs itself is gone once it returns.
    final DeleteReferencesResponse counted = countReferences(opContext, urn);
    final HardDeleteDispatcher.Offer offer =
        dispatcher.offer(opContext, HardDeleteRequest.references(urn));
    if (offer.outcome() == HardDeleteDispatcher.Outcome.DECLINED) {
      return deleteEntityService.deleteReferencesTo(opContext, urn, false);
    }
    // The dry run reads the graph only. After an entity delete dropped the edges, the referrers it
    // kept are only in its list, which the dispatcher counted while routing.
    if (offer.references() != null && offer.references() > counted.getTotal()) {
      counted.setTotal(offer.references());
    }
    return offer.outcome() == HardDeleteDispatcher.Outcome.QUEUED
        ? counted.setQueued(true)
        : counted;
  }

  /**
   * Deletes the values of {@code aspectsToDelete} associated with {@code urn} between {@code
   * startTimeMillis} and {@code endTimeMillis}; the caller has already authorized it.
   *
   * @param startTimeMillis null deletes from the oldest value
   * @param endTimeMillis null deletes up to the most recent value
   * @return the total number of documents deleted
   */
  public long deleteTimeseriesAspects(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final List<String> aspectsToDelete,
      @Nullable final Long startTimeMillis,
      @Nullable final Long endTimeMillis) {
    if (aspectsToDelete.isEmpty()) {
      return 0L;
    }

    long totalNumberOfDocsDeleted = 0;

    final Filter filter = timeseriesFilter(urn, startTimeMillis, endTimeMillis);

    // Delete all the timeseries aspects by the filter.
    final String entityType = urn.getEntityType();
    for (final String aspect : aspectsToDelete) {
      DeleteAspectValuesResult result =
          timeseriesAspectService.deleteAspectValues(opContext, entityType, aspect, filter);
      totalNumberOfDocsDeleted += result.getNumDocsDeleted();

      log.debug(
          "Number of timeseries docs deleted for entity:{}, aspect:{}, urn:{}, startTime:{}, endTime:{}={}",
          entityType,
          aspect,
          urn,
          startTimeMillis,
          endTimeMillis,
          result.getNumDocsDeleted());
    }
    return totalNumberOfDocsDeleted;
  }

  /** The documents {@link #deleteTimeseriesAspects} deletes, matched by the same filter. */
  private long countTimeseries(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final List<String> aspects,
      @Nullable final Long startTimeMillis,
      @Nullable final Long endTimeMillis) {
    if (aspects.isEmpty()) {
      return 0L;
    }
    final Filter filter = timeseriesFilter(urn, startTimeMillis, endTimeMillis);
    long total = 0;
    for (final String aspect : aspects) {
      total +=
          timeseriesAspectService.countByFilter(opContext, urn.getEntityType(), aspect, filter);
    }
    return total;
  }

  /**
   * The dry run of the references cleanup, taken before the cleanup is offered. A dry run that
   * fails is {@code -1}, not a failed request: the count is only reported.
   */
  @Nonnull
  private DeleteReferencesResponse countReferences(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    try {
      return deleteEntityService.deleteReferencesTo(opContext, urn, true);
    } catch (RuntimeException e) {
      log.warn(
          "Could not count the references to {} before offering its cleanup; reporting -1", urn, e);
      return new DeleteReferencesResponse()
          .setTotal(-1)
          .setRelatedAspects(new RelatedAspectArray());
    }
  }

  /** The count, or -1 when it fails or the store cannot count: the count is only reported. */
  private static long countOrUnknown(
      @Nonnull final Supplier<Number> count, @Nonnull final String what, @Nonnull final Urn urn) {
    try {
      return count.get().longValue();
    } catch (RuntimeException e) {
      log.warn("Could not count {} for {} for a queued delete; reporting -1", what, urn, e);
      return -1L;
    }
  }

  /**
   * The timeseries values of {@code urn} between {@code startTimeMillis} and {@code endTimeMillis}
   * (null ends are open), as {@link #deleteTimeseriesAspects} deletes them; a caller counts with
   * the same filter.
   */
  @Nonnull
  public static Filter timeseriesFilter(
      @Nonnull final Urn urn,
      @Nullable final Long startTimeMillis,
      @Nullable final Long endTimeMillis) {
    final List<Criterion> criteria = new ArrayList<>();
    criteria.add(CriterionUtils.buildCriterion("urn", Condition.EQUAL, urn.toString()));
    if (startTimeMillis != null) {
      criteria.add(
          CriterionUtils.buildCriterion(
              ES_FIELD_TIMESTAMP, Condition.GREATER_THAN_OR_EQUAL_TO, startTimeMillis.toString()));
    }
    if (endTimeMillis != null) {
      criteria.add(
          CriterionUtils.buildCriterion(
              ES_FIELD_TIMESTAMP, Condition.LESS_THAN_OR_EQUAL_TO, endTimeMillis.toString()));
    }
    return QueryUtils.getFilterFromCriteria(criteria);
  }

  /**
   * The versions the entity has now, when the dispatcher or the bounded delete needs them; empty
   * when the entity does not exist, and without a read when neither needs them.
   */
  @Nonnull
  private Optional<DeleteCeiling> capture(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    return dispatcher != null || reliableHardDelete.isEnabled()
        ? reliableHardDelete.capture(opContext, urn)
        : Optional.empty();
  }

  /** Today's entity delete. */
  @Nonnull
  private RollbackRunResult deleteHere(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Optional<DeleteCeiling> versions) {
    return reliableHardDelete.isEnabled()
        ? reliableHardDelete.delete(opContext, urn, versions).rollbackRunResult()
        : entityService.deleteUrn(opContext, urn);
  }

  /**
   * Hard-deletes the column (schemaField) entities of the dataset {@code urn}, which must go before
   * {@code urn}: its stored schema is what names them, so a delete that stops part-way can be
   * repeated. Does nothing when {@link DeleteEntityService#deletesColumnsOf} says no, or for a
   * delete the validators refuse. Any failure is thrown and leaves {@code urn} in place. The
   * columns are not offered to the dispatcher and are not limited in number: once {@code urn} is
   * gone nothing names them, so any left behind could never be found.
   *
   * <p>Only the columns' own rows go. Their references are not cleaned up: that would rewrite the
   * {@code fineGrainedLineages} of other datasets. The key delete removes the columns' graph edges,
   * so column-level lineage into them stops showing, and comes back only when the downstream
   * lineage is written again.
   *
   * <p>A column is bounded exactly as {@code urn} is. When deletes are bounded, a column written
   * after its versions were read is kept and fails the request, and the columns of an entity that
   * was created again or written to since {@code versions} was captured are not touched, because
   * that entity is kept. When deletes are unbounded, {@code urn} goes in whatever state it is in,
   * and its columns with it.
   *
   * @param versions what the delete of {@code urn} is bounded by, as captured for it
   */
  @Nonnull
  public ColumnDelete deleteColumnsOf(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Optional<DeleteCeiling> versions) {
    if (!deleteEntityService.deletesColumnsOf(opContext, urn)) {
      return new ColumnDelete(0, versions);
    }
    final Set<Urn> columns = DatasetColumns.existing(entityService, opContext, urn);
    if (columns.isEmpty()) {
      return new ColumnDelete(0, versions);
    }
    validateDelete(opContext, urn);
    final Map<Urn, Optional<DeleteCeiling>> columnVersions = new LinkedHashMap<>();
    columns.forEach(
        column ->
            columnVersions.put(
                column,
                reliableHardDelete.isEnabled()
                    ? reliableHardDelete.capture(opContext, column)
                    : Optional.empty()));
    if (reliableHardDelete.isEnabled()
        && (!isStillTheEntity(opContext, urn, versions)
            || isWrittenSince(opContext, urn, versions))) {
      return new ColumnDelete(0, versions.map(HardDeleteService::withoutSchema));
    }
    columnVersions.forEach((column, bound) -> deleteHere(opContext, column, bound));
    return new ColumnDelete(columnVersions.size(), versions);
  }

  private static DeleteCeiling withoutSchema(@Nonnull final DeleteCeiling versions) {
    final Map<String, Long> aspectVersions = new HashMap<>(versions.aspectVersions());
    aspectVersions.remove(SCHEMA_METADATA_ASPECT_NAME);
    return new DeleteCeiling(aspectVersions, versions.keyCreatedOnMillis());
  }

  /** False when {@code urn} is gone, or was created again, since {@code versions} was captured. */
  public boolean isStillTheEntity(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Optional<DeleteCeiling> versions) {
    final Optional<Long> capturedKey = versions.map(DeleteCeiling::keyCreatedOnMillis);
    final Optional<Long> storedKey =
        reliableHardDelete.capture(opContext, urn).map(DeleteCeiling::keyCreatedOnMillis);
    return storedKey.isPresent() && storedKey.equals(capturedKey);
  }

  /**
   * True when {@code urn} has an aspect newer than {@code versions}, so a bounded delete keeps it.
   * An aspect removed since doesn't count: the delete still goes ahead.
   */
  private boolean isWrittenSince(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Optional<DeleteCeiling> versions) {
    final Map<String, Long> captured = versions.map(DeleteCeiling::aspectVersions).orElse(Map.of());
    final Map<String, Long> stored =
        reliableHardDelete
            .capture(opContext, urn)
            .map(DeleteCeiling::aspectVersions)
            .orElse(Map.of());
    return stored.entrySet().stream()
        .anyMatch(aspect -> aspect.getValue() > captured.getOrDefault(aspect.getKey(), 0L));
  }

  /**
   * The entities that may depend on {@code urn}, read before its key delete drops the graph edges:
   * {@link DeleteEntityService#findDependents} and what each {@link DependentEntityCleanup} knows
   * of. Nothing is read with {@code hardDelete.delete-dependents-enabled} off.
   *
   * @param atLeast the graph is read until this many are found ({@link #overRequestLimit()} inside
   *     a request, which only needs to know whether there are more than its limit); {@link
   *     Integer#MAX_VALUE} reads every page; once the graph and index give this many, no cleanup is
   *     asked
   */
  @Nonnull
  private List<Urn> dependentCandidates(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn, final int atLeast) {
    if (!deleteEntityService.isDeleteDependentsEnabled()) {
      return List.of();
    }
    final Set<Urn> candidates =
        new LinkedHashSet<>(deleteEntityService.findDependents(opContext, urn, atLeast));
    if (candidates.size() >= atLeast) {
      // Already over the request's limit: the over-limit mode decides on these, so no cleanup's
      // list is read.
      return List.copyOf(candidates);
    }
    dependentCleanups
        .get()
        .forEach(cleanup -> candidates.addAll(cleanup.knownDependents(opContext, urn)));
    return List.copyOf(candidates);
  }

  /** One more than {@code hardDelete.dependents-in-request-limit}: enough to tell it is over. */
  private int overRequestLimit() {
    final int limit = deleteEntityService.getDependentDeleteLimit();
    return limit == Integer.MAX_VALUE ? limit : limit + 1;
  }

  /** {@link #dependentCandidates}, within the limit of one request. */
  @Nonnull
  private List<Urn> dependentsInRequest(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    return withinLimit(opContext, urn, dependentCandidates(opContext, urn, overRequestLimit()));
  }

  /**
   * {@code candidates} when there are at most {@code hardDelete.dependents-in-request-limit} of
   * them. Above it, the over-limit mode decides before anything is deleted: {@link
   * GraphReferenceOverLimit#REFUSE} fails the delete, and {@link GraphReferenceOverLimit#SKIP}
   * deletes none of them (warned and counted), leaving them to the consistency checks.
   */
  @Nonnull
  private List<Urn> withinLimit(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final List<Urn> candidates) {
    final int limit = deleteEntityService.getDependentDeleteLimit();
    if (candidates.size() <= limit) {
      return candidates;
    }
    if (overLimit == GraphReferenceOverLimit.REFUSE) {
      throw new GraphReferenceLimitExceededException(urn, candidates.size(), limit);
    }
    log.warn(
        "Hard-deleting {} without the {} or more entities that may depend on it: over the limit"
            + " of {} deleted in one request. They stay, still naming it, for the consistency"
            + " checks.",
        urn,
        candidates.size(),
        limit);
    opContext
        .getMetricUtils()
        .ifPresent(
            metricUtils ->
                metricUtils.incrementMicrometer(
                    DEPENDENTS_SKIPPED_METRIC, 1, "reason", "over_limit"));
    return List.of();
  }

  // Privilege: Delete Entity on the target is enough to delete its dependents (product
  // decision); no check per dependent.
  /**
   * Hard-deletes the {@code candidates} that depend on {@code target} ({@link
   * DeleteEntityService#isDependent}), once {@code target} is deleted or found already gone. Each
   * one: every {@link DependentEntityCleanup#beforeDelete}, the references to it, its timeseries
   * values, then its key, as the entity delete here does (bounded when {@code reliableHardDelete}
   * is on). One that is already gone is skipped. Any failure is thrown, so the request fails and a
   * new one deletes what is left. When {@code target} exists again before a dependent is deleted
   * (ingestion re-creates an entity, and its assertions, under the same urn), the pass stops: the
   * rest belong to the new entity. That is not a failure.
   */
  private void deleteDependents(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn target,
      @Nonnull final List<Urn> candidates) {
    int deleted = 0;
    for (final Urn candidate : candidates) {
      if (!deleteEntityService.isDependent(opContext, target, candidate)) {
        continue;
      }
      // Read again per dependent: a pass can take long enough for the target to be re-created.
      if (reliableHardDelete.capture(opContext, target).isPresent()) {
        log.warn(
            "Stopped deleting the entities that depended on {}: it exists again. Deleted {} of {}"
                + " found; the rest stay with it.",
            target,
            deleted,
            candidates.size());
        return;
      }
      // A dependent whose delete is refused keeps what goes before its key.
      validateDelete(opContext, candidate);
      for (final DependentEntityCleanup cleanup : dependentCleanups.get()) {
        cleanup.beforeDelete(opContext, candidate, target);
      }
      deleteEntityService.deleteReferencesTo(opContext, candidate, false);
      deleteTimeseriesAspects(
          opContext, candidate, timeseriesAspectNames(opContext, candidate), null, null);
      deleteHere(
          opContext,
          candidate,
          reliableHardDelete.isEnabled()
              ? reliableHardDelete.capture(opContext, candidate)
              : Optional.empty());
      deleted++;
    }
    if (!candidates.isEmpty()) {
      log.info(
          "Deleted {} entities that depended on {}, of {} found",
          deleted,
          target,
          candidates.size());
    }
  }

  @Nonnull
  private static List<String> timeseriesAspectNames(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    return opContext
        .getEntityRegistry()
        // A type this registry doesn't know has no timeseries aspects to delete.
        .findEntitySpec(urn.getEntityType())
        .stream()
        .flatMap(spec -> spec.getAspectSpecs().stream())
        .filter(AspectSpec::isTimeseries)
        .map(AspectSpec::getName)
        .collect(Collectors.toList());
  }

  /** {@link #deleteDependents} as a step of its own under {@code runHere}, when there are any. */
  private void deleteDependentsStep(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final List<Urn> dependents,
      @Nonnull
          final Function<Supplier<DeleteReferencesResponse>, DeleteReferencesResponse> runHere) {
    if (!dependents.isEmpty()) {
      runHere.apply(
          () -> {
            deleteDependents(opContext, urn, dependents);
            return noReferencesDeleted();
          });
    }
  }

  /**
   * Offers a version set's cascade delete to the dispatcher, with the versions the set has now, for
   * {@code VersionSetCascadeDeleter}, which runs it in this process when it is not taken.
   *
   * @return true when it was taken
   */
  public boolean offerVersionSet(
      @Nonnull final OperationContext opContext, @Nonnull final Urn versionSetUrn) {
    return capture(opContext, versionSetUrn)
        .map(versions -> HardDeleteRequest.versionSet(versionSetUrn, versions))
        .map(request -> offered(opContext, request))
        .orElse(false);
  }

  private boolean offered(
      @Nonnull final OperationContext opContext, @Nonnull final HardDeleteRequest request) {
    return dispatcher != null && dispatcher.dispatch(opContext, request);
  }

  private boolean offered(
      @Nonnull final OperationContext opContext,
      @Nonnull final HardDeleteRequest request,
      final boolean oneOfMany) {
    if (!oneOfMany) {
      return offered(opContext, request);
    }
    return dispatcher != null && dispatcher.dispatchOneOfMany(opContext, request);
  }

  private static DeleteReferencesResponse noReferencesDeleted() {
    return new DeleteReferencesResponse().setTotal(0).setRelatedAspects(new RelatedAspectArray());
  }

  /** What {@code deleteUrn} returns when it deleted nothing. */
  @Nonnull
  private static RollbackRunResult nothingDeletedHere() {
    return new RollbackRunResult(List.of(), 0, List.of());
  }
}
