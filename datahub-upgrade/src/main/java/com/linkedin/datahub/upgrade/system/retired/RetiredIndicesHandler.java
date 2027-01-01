package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.DELETED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FAILED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FOUND;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.SKIP_REASON;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.count;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.detail;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.ASPECT_SKIP_REASON;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.INDICES;

import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Drops a retired entity type's own indices: its Search V2 entity index, its semantic index and its
 * timeseries aspect indices, with their reindex backing and rollback copies. Runs after every other
 * handler, so the indices go only once the rest of the type's data is deleted. A rollback recreates
 * them, empty, and the next run drops them again.
 *
 * <p>A deleting run first checks with {@link RolloutFinishedCheck#requireStillFinished} that the
 * rollout is still finished, which skips the tombstone with its reason if not. An index that's
 * already gone counts as dropped. An aspect tombstone drops nothing.
 *
 * <p>Record keys: {@code count.indices.found} (the type's indices that exist), {@code
 * count.indices.deleted} and {@code count.indices.failed} in a deleting run, {@code
 * indices.wouldDrop} in report-only mode, {@code indices.dropped}, {@code indices.notDropped} (each
 * index with the reason), {@code indices.ignored} (names a wildcard matched that aren't the type's)
 * and {@code indices.skipReason}.
 */
@Slf4j
public class RetiredIndicesHandler implements RetiredTombstoneHandler {

  static final String ID = "dropIndices";

  private final RetiredEntityTypeIndices indices;
  private final RolloutFinishedCheck rolloutFinishedCheck;

  public RetiredIndicesHandler(
      @Nonnull final RetiredEntityTypeIndices indices,
      @Nonnull final RolloutFinishedCheck rolloutFinishedCheck) {
    this.indices = indices;
    this.rolloutFinishedCheck = rolloutFinishedCheck;
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Override
  public void handle(@Nonnull final RetiredTombstoneRun run) {
    final RetiredTombstone tombstone = run.getTombstone();
    if (tombstone.isAspect()) {
      run.report(detail(INDICES, SKIP_REASON), ASPECT_SKIP_REASON);
      return;
    }
    if (!run.isReportOnly()) {
      rolloutFinishedCheck.requireStillFinished(run);
    }
    final OperationContext opContext = run.getOpContext();
    final RetiredEntityTypeIndices.Found found = indices.find(opContext, tombstone.entityType());
    run.report(count(INDICES, FOUND), String.valueOf(found.indices().size()));
    if (!found.ignored().isEmpty()) {
      run.report(detail(INDICES, "ignored"), String.join(",", found.ignored()));
    }
    final String names =
        join(found.indices().stream().map(RetiredEntityTypeIndices.OwnIndex::name).toList());
    if (run.isReportOnly()) {
      run.report(detail(INDICES, "wouldDrop"), names);
      return;
    }
    final RetiredEntityTypeIndices.Dropped dropped = indices.drop(opContext, found.indices());
    run.report(count(INDICES, DELETED), String.valueOf(dropped.dropped().size()));
    run.report(count(INDICES, FAILED), String.valueOf(dropped.failed().size()));
    run.report(detail(INDICES, "dropped"), join(dropped.dropped()));
    if (!dropped.failed().isEmpty()) {
      run.report(
          detail(INDICES, "notDropped"),
          dropped.failed().entrySet().stream()
              .map(entry -> entry.getKey() + ": " + entry.getValue())
              .collect(Collectors.joining("; ")));
      throw new IllegalStateException(
          "Couldn't drop "
              + dropped.failed().size()
              + " index(es) of "
              + tombstone.entityType()
              + ": "
              + String.join(",", dropped.failed().keySet()));
    }
    log.info("{}: dropped the indices of {}: {}", ID, tombstone.entityType(), names);
  }

  @Nonnull
  private static String join(@Nonnull final Collection<String> names) {
    return names.isEmpty() ? "none" : String.join(",", names);
  }
}
