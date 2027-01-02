package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.TimeseriesFieldCollectionSpec;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.timeseries.GenericTimeseriesDocument;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Reports, without stopping the tombstone, the usage statistics that name a urn of a retired entity
 * type as a top user: {@code userCounts[].user} of {@code datasetUsageStatistics} and the other
 * usage aspects. These are timeseries documents, held by the search index alone, which the cleanup
 * can't edit; retention ages them out.
 *
 * <p>For each timeseries aspect with a {@code userCounts} collection keyed by {@code user}, it
 * counts the documents whose {@code userCounts.user} starts with {@code urn:li:<type>:}. The total
 * goes under {@code count.<id>.skipped}, "left on purpose", which never stops a tombstone; it finds
 * nothing. Each aspect's count goes under {@code <id>.<aspect>}, and the first entities whose
 * statistics hold the type's urns are its samples. The prefix matches without regard to case: a
 * timeseries {@code START_WITH} filter is a case-insensitive wildcard.
 *
 * <p>Since it only reports, an aspect whose index can't be searched doesn't fail the tombstone: its
 * error goes under {@code <id>.<aspect>.error} and the other aspects are still counted.
 */
@Slf4j
public class UsageTopUserReferenceLookup implements RetiredReferenceLookup {

  static final String ID = "usageTopUsers";

  static final String COLLECTION = "userCounts";
  static final String KEY = "user";
  static final String FIELD = COLLECTION + "." + KEY;
  static final String TIMESTAMP_FIELD = "timestampMillis";

  private final TimeseriesAspectService timeseriesAspectService;

  public UsageTopUserReferenceLookup(
      @Nonnull final TimeseriesAspectService timeseriesAspectService) {
    this.timeseriesAspectService =
        Objects.requireNonNull(timeseriesAspectService, "timeseriesAspectService");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "usage statistics' top users, which the cleanup leaves to retention";
  }

  /** No: top users are urns of entities, not search fields. */
  @Override
  public boolean looksUpAspects() {
    return false;
  }

  @Nonnull
  @Override
  public Level level() {
    return Level.WARN;
  }

  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final OperationContext opContext = run.getOpContext();
    final Filter filter =
        newFilter(
            buildCriterion(
                FIELD,
                Condition.START_WITH,
                RetiredRecordLookup.urnPrefix(run.getTombstone().entityType())));
    final Map<String, Long> byAspect = new TreeMap<>();
    final Set<String> sampled = new LinkedHashSet<>();
    final List<RetiredReferenceFindings.Sample> samples = new ArrayList<>();
    long total = 0;
    boolean first = true;
    for (UsageAspect usage : usageAspects(run)) {
      if (!first) {
        run.renewLock();
      }
      first = false;
      final long count;
      try {
        count =
            timeseriesAspectService.countByFilter(
                opContext, usage.entityName(), usage.aspectName(), filter);
      } catch (RuntimeException e) {
        reportError(run, usage, e);
        continue;
      }
      List<GenericTimeseriesDocument> documents = List.of();
      if (count > 0 && samples.size() < RetiredRecordKeys.MAX_SAMPLES) {
        // The count stands without its samples.
        try {
          documents =
              timeseriesAspectService
                  .scrollAspects(
                      opContext,
                      usage.entityName(),
                      usage.aspectName(),
                      filter,
                      List.of(
                          new SortCriterion()
                              .setField(TIMESTAMP_FIELD)
                              .setOrder(SortOrder.DESCENDING)),
                      null,
                      RetiredRecordKeys.MAX_SAMPLES,
                      null,
                      null)
                  .getDocuments();
        } catch (RuntimeException e) {
          reportError(run, usage, e);
        }
      }
      byAspect.merge(usage.aspectName(), count, Long::sum);
      total += count;
      for (GenericTimeseriesDocument document : documents) {
        if (samples.size() < RetiredRecordKeys.MAX_SAMPLES
            && sampled.add(usage.aspectName() + " " + document.getUrn())) {
          samples.add(
              new RetiredReferenceFindings.Sample(
                  document.getUrn(), usage.aspectName() + "." + FIELD));
        }
      }
    }
    byAspect.forEach(
        (aspect, count) -> run.report(RetiredRecordKeys.detail(ID, aspect), String.valueOf(count)));
    return new RetiredReferenceFindings(0, total, 0, samples, null, null);
  }

  /** The timeseries aspects with a {@code userCounts} collection keyed by {@code user}. */
  @Nonnull
  static List<UsageAspect> usageAspects(@Nonnull final RetiredTombstoneRun run) {
    final List<UsageAspect> aspects = new ArrayList<>();
    for (EntitySpec entity : run.getOpContext().getEntityRegistry().getEntitySpecs().values()) {
      for (AspectSpec aspect : entity.getAspectSpecs()) {
        if (aspect.isTimeseries()
            && aspect.getTimeseriesFieldCollectionSpecs().stream()
                .anyMatch(UsageTopUserReferenceLookup::isUserCounts)) {
          aspects.add(new UsageAspect(entity.getName(), aspect.getName()));
        }
      }
    }
    aspects.sort(
        Comparator.comparing(UsageAspect::aspectName).thenComparing(UsageAspect::entityName));
    return aspects;
  }

  private static boolean isUserCounts(@Nonnull final TimeseriesFieldCollectionSpec collection) {
    return COLLECTION.equals(collection.getName())
        && KEY.equals(collection.getTimeseriesFieldCollectionAnnotation().getKey());
  }

  /** One timeseries aspect of one entity type. */
  record UsageAspect(@Nonnull String entityName, @Nonnull String aspectName) {}

  /** Timeseries fields, which expire with retention and which the catalog lookup leaves. */
  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of();
  }

  private static void reportError(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final UsageAspect usage,
      @Nonnull final RuntimeException e) {
    log.warn(
        "Couldn't read the top users of {} in {} {}",
        run.getTombstone().key(),
        usage.entityName(),
        usage.aspectName(),
        e);
    run.report(
        RetiredRecordKeys.detail(ID, usage.aspectName() + "." + RetiredRecordKeys.ERROR),
        RetiredRecordKeys.cut(DeleteRetiredEntitiesStep.describe(e)));
  }
}
